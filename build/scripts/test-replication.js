// End-to-end replication checks against three RUNNING nodes (HTTP only).
//   URL_HERA / URL_ARTEMIS / URL_ATHENA default to localhost:3000/3001/3002.
//   node scripts/test-replication.js [--runs=3]
// Needs INTERNAL_TOKEN only if you call /internal directly (the duplicate-delivery check does).
const URLS = {
  hera: process.env.URL_HERA || 'http://127.0.0.1:3000',
  artemis: process.env.URL_ARTEMIS || 'http://127.0.0.1:3001',
  athena: process.env.URL_ATHENA || 'http://127.0.0.1:3002',
};
const TOKEN = process.env.INTERNAL_TOKEN || 'dev-token';
const runs = Number((process.argv.find((a) => a.startsWith('--runs=')) || '--runs=1').slice(7));

async function call(node, method, path, body) {
  const res = await fetch(`${URLS[node]}${path}`, {
    method,
    headers: { 'content-type': 'application/json', ...(path.startsWith('/internal') ? { 'x-internal-token': TOKEN } : {}) },
    body: body ? JSON.stringify(body) : undefined,
  });
  return { status: res.status, body: await res.json().catch(() => ({})) };
}
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const trip = (extra = {}) => ({
  vendor_name: 'Helix', tpep_pickup_datetime: '2025-01-04 08:00:00', tpep_dropoff_datetime: '2025-01-04 08:20:00',
  trip_distance: 1.5, total_amount: 10, ...extra,
});

async function getRow(node, id) {
  const r = await call(node, 'GET', `/api/trips/${id}?`);
  return r.status === 200 ? r.body.row : null;
}
async function flushAll() { for (const n of Object.keys(URLS)) await call(n, 'POST', '/api/replication/flush'); }
async function until(fn, label, tries = 20) {
  for (let i = 0; i < tries; i++) { await flushAll(); if (await fn()) return; await sleep(300); }
  throw new Error(`timed out waiting for: ${label}`);
}
async function setState(node, flags) { await call(node, 'POST', '/api/node-state', flags); }
async function reset() {
  for (const n of Object.keys(URLS)) await setState(n, { block_inbound: false, block_outbound: false });
}

const results = [];
function check(cond, msg) { if (!cond) throw new Error(`assertion failed: ${msg}`); }

const cases = {
  async 'shard -> central (insert on artemis reaches hera, not athena)'() {
    const ins = (await call('artemis', 'POST', '/api/trips', trip())).body;
    const id = ins.row.trip_id;
    check(id % 2 === 0, `artemis allocated an even id (got ${id})`);
    await until(async () => (await call('hera', 'GET', `/api/trips/${id}?`)).status === 200, 'hera has the row');
    check((await call('athena', 'GET', `/api/trips/${id}?`)).body.served_by !== 'athena', 'athena must not store an even id');
  },

  async 'central -> shard (update on hera reaches the owner shard)'() {
    const id = 3;
    await call('hera', 'PUT', `/api/trips/${id}`, { total_amount: 77.7 });
    await until(async () => Number((await getRow('athena', id)).total_amount) === 77.7, 'athena updated');
    check(Number((await getRow('hera', id)).total_amount) === 77.7, 'hera updated');
  },

  async 'write sent to the wrong shard is forwarded to the owner'() {
    const r = await call('artemis', 'PUT', '/api/trips/5', { total_amount: 11.1 });
    check(r.status === 200 && r.body.handled_by === 'athena', `forwarded to athena (got ${r.status} ${JSON.stringify(r.body)})`);
    await until(async () => Number((await getRow('hera', 5)).total_amount) === 11.1, 'hera sees forwarded write');
  },

  async 'delete replicates as a tombstone'() {
    const id = (await call('athena', 'POST', '/api/trips', trip())).body.row.trip_id;
    await until(async () => !!(await getRow('hera', id)), 'hera has the row');
    await call('hera', 'DELETE', `/api/trips/${id}`);
    await until(async () => (await call('athena', 'GET', `/api/trips/${id}?`)).status === 404, 'athena deleted it');
  },

  async 'duplicate delivery is harmless'() {
    // A stale version (older than anything stored) so this check never changes real data.
    const note = { origin_node: 'artemis', note_id: Date.now() * 1000 + Math.floor(Math.random() * 1000),
      operation: 'update', trip_id: 2,
      payload: { ...trip({ total_amount: 5 }), last_modified: 0, last_origin: '', is_deleted: 0 } };
    const a = await call('hera', 'POST', '/internal/replicate', note);
    const b = await call('hera', 'POST', '/internal/replicate', note);
    check(['applied', 'stale'].includes(a.body.status) && b.body.status === 'duplicate', `got ${a.body.status}/${b.body.status}`);
    check(Number((await getRow('hera', 2)).total_amount) !== 5, 'stale note did not overwrite newer data');
  },

  async 'Step 4 case 1+2: central down, shard write queues, central recovers and catches up'() {
    await setState('hera', { block_inbound: true });
    const id = (await call('artemis', 'POST', '/api/trips', trip({ total_amount: 21 }))).body.row.trip_id;
    check(!(await getRow('artemis', id)) === false, 'artemis accepted the write while hera is down');
    await flushAll();
    const pending = (await call('artemis', 'GET', '/api/outbox')).body.rows;
    check(pending.some((n) => n.trip_id === id && n.status === 'PENDING'), 'note stays PENDING');
    check((await call('hera', 'GET', `/api/trips/${id}?local=1`)).status !== 500, 'hera still answers');
    await setState('hera', { block_inbound: false });
    await until(async () => (await call('artemis', 'GET', '/api/outbox')).body.rows.every((n) => n.trip_id !== id), 'note delivered');
    check(!!(await getRow('hera', id)), 'hera caught up');
  },

  async 'Step 4 case 3+4: shard down, central write queues, shard recovers and catches up'() {
    await setState('athena', { block_inbound: true });
    await call('hera', 'PUT', '/api/trips/7', { total_amount: 31.3 });
    await flushAll();
    check((await call('hera', 'GET', '/api/outbox')).body.rows.some((n) => n.trip_id === 7), 'note PENDING at hera');
    // users are shielded: reading 507 via artemis falls back to hera
    const viaArtemis = await call('artemis', 'GET', '/api/trips/7');
    check(viaArtemis.status === 200 && viaArtemis.body.served_by === 'hera', `failover read served by hera (got ${viaArtemis.body.served_by})`);
    // a write for athena's row sent to artemis lands on hera and is queued for athena
    const w = await call('artemis', 'PUT', '/api/trips/9', { total_amount: 41.4 });
    check(w.status === 200 && w.body.handled_by === 'hera', `fallback write handled by hera (got ${w.body.handled_by})`);
    await setState('athena', { block_inbound: false });
    await until(async () => Number((await getRow('athena', 7)).total_amount) === 31.3
      && Number((await getRow('athena', 9)).total_amount) === 41.4, 'athena caught up');
  },

  async 'recovery: a node that lost rows repairs itself with reconcile (needs TEST_DB_ATHENA_PORT)'() {
    if (!process.env.TEST_DB_ATHENA_PORT) { console.log('     (skipped: set TEST_DB_ATHENA_PORT, TEST_DB_USER, TEST_DB_PASSWORD, DB_NAME)'); return; }
    const mysql = require('mysql2/promise');
    const conn = await mysql.createConnection({ host: '127.0.0.1', port: Number(process.env.TEST_DB_ATHENA_PORT),
      user: process.env.TEST_DB_USER || 'root', password: process.env.TEST_DB_PASSWORD || '', database: process.env.DB_NAME || 'stadvdb_mco2' });
    try {
      const before = Number((await call('athena', 'GET', '/api/verify')).body.rows);
      await conn.query('DELETE FROM trips WHERE trip_id IN (13, 15, 17)'); // simulate data lost in a crash/restore
      check(Number((await call('athena', 'GET', '/api/verify')).body.rows) === before - 3, 'rows were lost');
      const r = await call('athena', 'POST', '/api/recovery/reconcile', { full: true });
      check(r.body.reconcile.peers.hera.repaired >= 3, `reconcile repaired rows (got ${JSON.stringify(r.body.reconcile.peers)})`);
      check(Number((await call('athena', 'GET', '/api/verify')).body.rows) === before, 'row count restored');
    } finally { await conn.end(); }
  },

  async 'ordering: update then delete queued while target down end deleted, in order'() {
    const id = (await call('hera', 'POST', '/api/trips', trip({ total_amount: 1 }))).body.row.trip_id;
    await until(async () => !!(await getRow(id % 2 ? 'athena' : 'artemis', id)), 'shard has the row');
    const shard = id % 2 ? 'athena' : 'artemis';
    await setState(shard, { block_inbound: true });
    await call('hera', 'PUT', `/api/trips/${id}`, { total_amount: 2 });
    await call('hera', 'DELETE', `/api/trips/${id}`);
    await setState(shard, { block_inbound: false });
    await until(async () => !(await getRow(shard, id)), 'row deleted on shard');
  },

  async 'Step 3 case 3: concurrent writes to the same row converge everywhere'() {
    const id = 11; // athena's row; write at hera and athena "at the same time"
    await setState('hera', { block_outbound: true });
    await setState('athena', { block_outbound: true });
    await Promise.all([
      call('hera', 'PUT', `/api/trips/${id}`, { total_amount: 100 }),
      call('athena', 'PUT', `/api/trips/${id}`, { total_amount: 200 }),
    ]);
    await setState('hera', { block_outbound: false });
    await setState('athena', { block_outbound: false });
    await until(async () => {
      const [h, a] = [await getRow('hera', id), await getRow('athena', id)];
      return Number(h.total_amount) === Number(a.total_amount) && h.last_modified === a.last_modified;
    }, 'hera and athena agree');
  },
};

(async () => {
  let failed = 0;
  for (let run = 1; run <= runs; run++) {
    for (const [name, fn] of Object.entries(cases)) {
      await reset();
      const t0 = Date.now();
      try { await fn(); results.push({ run, name, ok: true }); console.log(`PASS run ${run}  ${name}  (${Date.now() - t0} ms)`); }
      catch (err) { failed++; results.push({ run, name, ok: false }); console.log(`FAIL run ${run}  ${name}\n     ${err.message}`); }
    }
  }
  await reset();
  console.log(`\n${results.length - failed}/${results.length} passed`);
  process.exit(failed ? 1 : 0);
})();
