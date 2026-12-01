// Replication: outbox (sender side), delivery worker, and receiver.
//
//  write -> [trips change + outbox note in ONE transaction] -> worker delivers note
//        -> receiver [applies row image + writes receipt in ONE transaction]
//
// Rules: only an original write creates an outbox note; the receiver never does.
// Conflicts are resolved last-writer-wins on (last_modified, last_origin).
const cfg = require('./config');
const db = require('./db');
const transport = require('./transport');

const COLUMNS = ['vendor_name', 'tpep_pickup_datetime', 'tpep_dropoff_datetime', 'trip_distance', 'total_amount'];

class HttpError extends Error {
  constructor(status, message, extra = {}) {
    super(message);
    this.status = status;
    Object.assign(this, extra);
  }
}

// ---------- node_state (the "switch board") ----------

async function getFlag(name, conn) {
  const run = conn ? (s, p) => conn.query(s, p).then(([r]) => r) : db.query;
  const rows = await run('SELECT value FROM node_state WHERE name = ?', [name]);
  return rows.length > 0 && rows[0].value === '1';
}

async function setFlag(name, on) {
  await db.query(
    'INSERT INTO node_state (name, value) VALUES (?, ?) ON DUPLICATE KEY UPDATE value = VALUES(value)',
    [name, on ? '1' : '0']
  );
}

// ---------- helpers ----------

function toDatetime(value, field) {
  const s = String(value ?? '').trim().replace('T', ' ').replace(/\.\d+/, '').replace(/Z$/, '');
  if (!/^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$/.test(s)) throw new HttpError(400, `${field} must be YYYY-MM-DD HH:MM:SS`);
  return s;
}

function cleanFields(input, existing) {
  const merged = { ...(existing || {}), ...input };
  const out = {
    vendor_name: String(merged.vendor_name ?? '').trim(),
    tpep_pickup_datetime: toDatetime(merged.tpep_pickup_datetime, 'tpep_pickup_datetime'),
    tpep_dropoff_datetime: toDatetime(merged.tpep_dropoff_datetime, 'tpep_dropoff_datetime'),
    trip_distance: Number(merged.trip_distance),
    total_amount: Number(merged.total_amount),
  };
  if (!out.vendor_name) throw new HttpError(400, 'vendor_name is required');
  if (!Number.isFinite(out.trip_distance) || out.trip_distance < 0) throw new HttpError(400, 'trip_distance must be a number >= 0');
  if (!Number.isFinite(out.total_amount) || out.total_amount < 0) throw new HttpError(400, 'total_amount must be a number >= 0');
  return out;
}

// Who should hear about a write that started here?
function targetFor(tripId) {
  return cfg.nodeId === 'hera' ? cfg.ownerOf(tripId) : 'hera';
}

// Next insert ID from this node's own range. Must run inside a transaction.
async function allocateId(conn) {
  const { start, step } = cfg.idAllocation;
  await conn.query("INSERT IGNORE INTO node_state (name, value) VALUES ('next_id', ?)", [String(start)]);
  const [[row]] = await conn.query("SELECT value FROM node_state WHERE name = 'next_id' FOR UPDATE");
  const id = Number(row.value);
  await conn.query("UPDATE node_state SET value = ? WHERE name = 'next_id'", [String(id + step)]);
  return id;
}

// ---------- sender: local write + outbox note (atomic) ----------

// op: 'insert' | 'update' | 'delete'. For insert, tripId may be null (allocate here).
async function writeLocal(op, tripId, input = {}, { isolation } = {}) {
  return db.withTransaction(async (conn) => {
    let id = tripId;
    if (op === 'insert' && (id === null || id === undefined)) id = await allocateId(conn);
    id = Number(id);
    if (!Number.isInteger(id) || id <= 0) throw new HttpError(400, 'Invalid trip_id');

    if (!cfg.ownsRow(cfg.nodeId, id)) {
      throw new HttpError(421, `${cfg.nodeId} does not store trip ${id}`, { owner: cfg.ownerOf(id) });
    }

    const [found] = await conn.query('SELECT * FROM trips WHERE trip_id = ? FOR UPDATE', [id]);
    const existing = found[0];
    const live = existing && !existing.is_deleted;

    if (op === 'insert' && live) throw new HttpError(409, `Trip ${id} already exists`);
    if (op !== 'insert' && !live) throw new HttpError(404, `Trip ${id} not found`);

    // Strictly increasing per row, even if clocks disagree
    const ts = Math.max(Date.now(), existing ? Number(existing.last_modified) + 1 : 0);
    const fields = op === 'delete' ? pick(existing) : cleanFields(input, op === 'update' ? existing : null);
    const row = { trip_id: id, ...fields, last_modified: ts, last_origin: cfg.nodeId, is_deleted: op === 'delete' ? 1 : 0 };

    if (existing) {
      await conn.query(
        `UPDATE trips SET vendor_name=?, tpep_pickup_datetime=?, tpep_dropoff_datetime=?, trip_distance=?,
                total_amount=?, last_modified=?, last_origin=?, is_deleted=? WHERE trip_id=?`,
        [row.vendor_name, row.tpep_pickup_datetime, row.tpep_dropoff_datetime, row.trip_distance,
          row.total_amount, row.last_modified, row.last_origin, row.is_deleted, id]
      );
    } else {
      await conn.query(
        `INSERT INTO trips (trip_id, vendor_name, tpep_pickup_datetime, tpep_dropoff_datetime, trip_distance,
                total_amount, last_modified, last_origin, is_deleted) VALUES (?,?,?,?,?,?,?,?,?)`,
        [id, row.vendor_name, row.tpep_pickup_datetime, row.tpep_dropoff_datetime, row.trip_distance,
          row.total_amount, row.last_modified, row.last_origin, row.is_deleted]
      );
    }

    // Same transaction: leave the note
    const [res] = await conn.query(
      'INSERT INTO outbox (origin_node, operation, trip_id, payload, target_node) VALUES (?,?,?,?,?)',
      [cfg.nodeId, op, id, JSON.stringify(row), targetFor(id)]
    );

    return { row, note_id: res.insertId, target: targetFor(id) };
  }, { isolation });
}

function pick(existing) {
  const out = {};
  for (const c of COLUMNS) out[c] = existing[c];
  return out;
}

// ---------- receiver: apply a note + write the receipt (atomic) ----------

// Returns 'applied' | 'stale' | 'skipped' | 'duplicate'. Never creates an outbox note.
async function applyEvent(note) {
  const { origin_node: origin, note_id: noteId, trip_id: tripId, payload } = note;
  if (!origin || !noteId || !payload) throw new HttpError(400, 'Malformed replication event');

  if (!cfg.ownsRow(cfg.nodeId, tripId)) return 'skipped';

  return db.withTransaction(async (conn) => {
    try {
      await conn.query('INSERT INTO replication_log (origin_node, note_id) VALUES (?, ?)', [origin, noteId]);
    } catch (err) {
      if (err.code === 'ER_DUP_ENTRY') return 'duplicate';
      throw err;
    }

    const p = payload;
    // Only overwrite if the incoming version is newer than what we hold
    const [upd] = await conn.query(
      `UPDATE trips SET vendor_name=?, tpep_pickup_datetime=?, tpep_dropoff_datetime=?, trip_distance=?,
              total_amount=?, last_modified=?, last_origin=?, is_deleted=?
       WHERE trip_id=? AND (last_modified < ? OR (last_modified = ? AND last_origin < ?))`,
      [p.vendor_name, p.tpep_pickup_datetime, p.tpep_dropoff_datetime, p.trip_distance, p.total_amount,
        p.last_modified, p.last_origin, p.is_deleted, tripId, p.last_modified, p.last_modified, p.last_origin]
    );
    if (upd.affectedRows > 0) return 'applied';

    // No older row to overwrite: either the row is missing (insert it) or ours is newer (ignore).
    const [ins] = await conn.query(
      `INSERT IGNORE INTO trips (trip_id, vendor_name, tpep_pickup_datetime, tpep_dropoff_datetime, trip_distance,
              total_amount, last_modified, last_origin, is_deleted) VALUES (?,?,?,?,?,?,?,?,?)`,
      [tripId, p.vendor_name, p.tpep_pickup_datetime, p.tpep_dropoff_datetime, p.trip_distance, p.total_amount,
        p.last_modified, p.last_origin, p.is_deleted]
    );
    return ins.affectedRows > 0 ? 'applied' : 'stale';
  });
}

// ---------- delivery worker (runs on every node) ----------

const BATCH = 20;
const MAX_BACKOFF_MS = 15000;
const retry = {}; // target -> { failures, notBefore }
let running = false;
let timer = null;

// One pass over the outbox. `force` ignores backoff timers (used by flush + startup).
async function tick({ force = false } = {}) {
  if (running) return { skipped: 'already running' };
  running = true;
  const summary = { delivered: 0, failed: 0, blocked: false };
  try {
    if (await getFlag('block_outbound')) {
      summary.blocked = true;
      return summary;
    }

    const targets = await db.query("SELECT DISTINCT target_node FROM outbox WHERE status = 'PENDING'");
    for (const { target_node: target } of targets) {
      const state = retry[target] || { failures: 0, notBefore: 0 };
      if (!force && Date.now() < state.notBefore) continue;

      const notes = await db.query(
        "SELECT * FROM outbox WHERE status = 'PENDING' AND target_node = ? ORDER BY note_id LIMIT ?",
        [target, BATCH]
      );

      for (const note of notes) { // oldest first; stop at the first failure so order is preserved
        try {
          await transport.post(target, '/internal/replicate', {
            origin_node: note.origin_node,
            note_id: note.note_id,
            operation: note.operation,
            trip_id: note.trip_id,
            payload: note.payload,
          });
          await db.query("UPDATE outbox SET status='APPLIED', applied_at=NOW(), last_error=NULL WHERE note_id=?", [note.note_id]);
          retry[target] = { failures: 0, notBefore: 0 };
          summary.delivered++;
        } catch (err) {
          const failures = (state.failures || 0) + 1;
          retry[target] = { failures, notBefore: Date.now() + Math.min(MAX_BACKOFF_MS, 1000 * 2 ** failures) };
          await db.query('UPDATE outbox SET attempts = attempts + 1, last_error = ? WHERE note_id = ?',
            [String(err.message).slice(0, 255), note.note_id]);
          summary.failed++;
          break;
        }
      }
    }
    return summary;
  } finally {
    running = false;
  }
}

// Scan immediately on startup (this IS the recovery trigger), then keep repeating.
function startWorker() {
  const safeTick = (opts) => tick(opts).catch((e) => console.error(`[${cfg.nodeId}] worker:`, e.message));
  safeTick({ force: true });
  timer = setInterval(safeTick, cfg.workerIntervalMs);
  timer.unref?.();
}

module.exports = { HttpError, writeLocal, applyEvent, tick, startWorker, getFlag, setFlag };
