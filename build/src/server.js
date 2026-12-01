// This is the web server for one node
const express = require('express');
const path = require('path');
const cfg = require('./config');
const db = require('./db');
const repl = require('./replication');
const transport = require('./transport');

const { HttpError } = repl;
const app = express();
app.use(express.json());

app.use(express.static(path.join(__dirname, 'public')));

const wrap = (fn) => (req, res, next) => fn(req, res, next).catch(next);

// Quick proof that the correct node is alive
app.get('/api/health', (req, res) => {
  res.json({
    ok: true,
    node: cfg.nodeId,
    role: cfg.role,
    fragment: cfg.fragment,
  });
});

// Read a few rows from THIS node's local MySQL
app.get('/api/trips', wrap(async (req, res) => {
  const limit = Math.min(Number(req.query.limit) || 10, 100);
  const offset = Math.max(Number(req.query.offset) || 0, 0);
  const rows = await db.query(
    'SELECT * FROM trips WHERE is_deleted = 0 ORDER BY trip_id LIMIT ? OFFSET ?', [limit, offset]);
  res.json({ node: cfg.nodeId, rows });
}));

// Read one trip. If this node doesn't store it, ask the owner (then hera) so callers don't care where it lives.
app.get('/api/trips/:id', wrap(async (req, res) => {
  const id = Number(req.params.id);
  if (!Number.isInteger(id) || id <= 0) throw new HttpError(400, 'Invalid trip_id');

  // A peer asking while this node is "down" (block_inbound) gets 503, same as the internal endpoints
  if (req.get('x-internal-token') && await repl.getFlag('block_inbound')) {
    throw new HttpError(503, `${cfg.nodeId} is not accepting traffic (block_inbound)`);
  }

  if (cfg.ownsRow(cfg.nodeId, id)) {
    const [row] = await db.query('SELECT * FROM trips WHERE trip_id = ? AND is_deleted = 0', [id]);
    if (!row) throw new HttpError(404, `Trip ${id} not found`);
    return res.json({ node: cfg.nodeId, served_by: cfg.nodeId, row });
  }

  for (const node of [cfg.ownerOf(id), 'hera']) {
    try {
      const { status, data } = await transport.get(node, `/api/trips/${id}`);
      return res.status(status).json({ ...data, node: cfg.nodeId, served_by: data.served_by || node });
    } catch (err) {
      if (!err.unreachable) throw err;
    }
  }
  throw new HttpError(503, `No node holding trip ${id} is reachable`);
}));

// Count and total, used to prove the fragments add up
app.get('/api/verify', wrap(async (req, res) => {
  const [r] = await db.query(
    `SELECT COUNT(*) AS row_count, COALESCE(SUM(total_amount),0) AS total_amount
     FROM trips WHERE is_deleted = 0`
  );
  const [p] = await db.query("SELECT COUNT(*) AS pending FROM outbox WHERE status = 'PENDING'");
  res.json({ node: cfg.nodeId, rows: r.row_count, total_amount: r.total_amount, pending_notes: p.pending });
}));

// ---------- user writes (insert / update / delete) ----------

// Run the write here if this node stores the row; otherwise forward it to the owner,
// and if the owner can't be reached, to hera (which stores everything and queues a note for the owner).
async function submit(op, id, fields, isolation) {
  const hasId = id !== null && id !== undefined;
  if (!hasId || cfg.ownsRow(cfg.nodeId, id)) {
    const result = await repl.writeLocal(op, hasId ? id : null, fields, { isolation });
    return { ...result, handled_by: cfg.nodeId };
  }

  const owner = cfg.ownerOf(id);
  const candidates = [owner, 'hera'].filter((n) => n !== cfg.nodeId);
  for (const node of candidates) {
    try {
      const data = await transport.post(node, '/internal/write', { op, id, fields, isolation });
      return { ...data, forwarded_from: cfg.nodeId };
    } catch (err) {
      if (!err.unreachable) throw new HttpError(err.status || 502, err.message);
    }
  }
  throw new HttpError(503, `Neither ${owner} nor hera is reachable; write not accepted`);
}

app.post('/api/trips', wrap(async (req, res) => {
  const { trip_id: id, isolation, ...fields } = req.body || {};
  res.status(201).json(await submit('insert', id ?? null, fields, isolation));
}));

app.put('/api/trips/:id', wrap(async (req, res) => {
  const { isolation, trip_id, ...fields } = req.body || {};
  res.json(await submit('update', Number(req.params.id), fields, isolation));
}));

app.delete('/api/trips/:id', wrap(async (req, res) => {
  res.json(await submit('delete', Number(req.params.id), {}, req.query.isolation));
}));

// ---------- internal node-to-node endpoints ----------

app.use('/internal', wrap(async (req, res, next) => {
  if (req.get('x-internal-token') !== cfg.internalToken) throw new HttpError(403, 'Bad internal token');
  if (await repl.getFlag('block_inbound')) throw new HttpError(503, `${cfg.nodeId} is not accepting traffic (block_inbound)`);
  next();
}));

// A note from another node's outbox
app.post('/internal/replicate', wrap(async (req, res) => {
  const status = await repl.applyEvent(req.body);
  res.json({ node: cfg.nodeId, status });
}));

// A user write that another node forwarded to us
app.post('/internal/write', wrap(async (req, res) => {
  const { op, id, fields, isolation } = req.body || {};
  const result = await repl.writeLocal(op, id ?? null, fields || {}, { isolation });
  res.json({ ...result, handled_by: cfg.nodeId });
}));

// A recovering peer asks for rows it should hold (it filters by its own ownership rule)
app.post('/internal/changes', wrap(async (req, res) => {
  const { requester, since = 0, after = 0 } = req.body || {};
  const limit = 500;
  const rows = await repl.changesFor(requester, Number(since), Number(after), limit);
  res.json({ node: cfg.nodeId, rows, more: rows.length === limit });
}));

// ---------- observability + failure simulation ----------

// What recovery is doing: pending notes per target, switches, and the last reconcile report
app.get('/api/recovery/status', wrap(async (req, res) => {
  res.json(await repl.recoveryStatus());
}));

// Pull-based repair: fetch rows this node is missing from its peers, then deliver pending notes
app.post('/api/recovery/reconcile', wrap(async (req, res) => {
  const reconcile = await repl.reconcile({ full: req.body?.full === true });
  const delivery = await repl.tick({ force: true });
  res.json({ reconcile, delivery });
}));

app.get('/api/outbox', wrap(async (req, res) => {
  const status = req.query.status === 'APPLIED' ? 'APPLIED' : req.query.status === 'ALL' ? null : 'PENDING';
  const limit = Math.min(Number(req.query.limit) || 50, 500);
  const rows = await db.query(
    `SELECT note_id, origin_node, operation, trip_id, target_node, status, attempts, last_error, created_at, applied_at
     FROM outbox ${status ? 'WHERE status = ?' : ''} ORDER BY note_id DESC LIMIT ?`,
    status ? [status, limit] : [limit]
  );
  res.json({ node: cfg.nodeId, rows });
}));

app.get('/api/node-state', wrap(async (req, res) => {
  res.json({
    node: cfg.nodeId,
    block_inbound: await repl.getFlag('block_inbound'),
    block_outbound: await repl.getFlag('block_outbound'),
  });
}));

// body: { block_inbound?: bool, block_outbound?: bool }
app.post('/api/node-state', wrap(async (req, res) => {
  for (const name of ['block_inbound', 'block_outbound']) {
    if (typeof req.body?.[name] === 'boolean') await repl.setFlag(name, req.body[name]);
  }
  res.json({
    node: cfg.nodeId,
    block_inbound: await repl.getFlag('block_inbound'),
    block_outbound: await repl.getFlag('block_outbound'),
  });
}));

// Run one delivery pass right now instead of waiting for the timer
app.post('/api/replication/flush', wrap(async (req, res) => {
  res.json({ node: cfg.nodeId, ...(await repl.tick({ force: true })) });
}));

// Catch errors and return JSON instead of crashing
app.use((err, req, res, next) => {
  const status = err.status || 500;
  if (status >= 500) console.error(`[${cfg.nodeId}]`, err.message);
  res.status(status).json({ error: err.message, node: cfg.nodeId, ...(err.owner ? { owner: err.owner } : {}) });
});

app.listen(cfg.port, () => {
  console.log(`[${cfg.nodeId}] role=${cfg.role} fragment=${cfg.fragment} listening on :${cfg.port}`);
  repl.startWorker();
});
