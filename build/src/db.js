// One shared pool of MySQL connections for this node
// Requests borrow a connection and give it back when done
const mysql = require('mysql2/promise');
const cfg = require('./config');

const pool = mysql.createPool({
  host: cfg.db.host,
  port: cfg.db.port,
  user: cfg.db.user,
  password: cfg.db.password,
  database: cfg.db.database,
  waitForConnections: true,
  connectionLimit: 10,
  queueLimit: 0,
  dateStrings: true, // keep DATETIME as 'YYYY-MM-DD HH:MM:SS' so rows round-trip between nodes
});

// A tiny helper to run SQL and give back just the rows
async function query(sql, params = []) {
  const [rows] = await pool.query(sql, params);
  return rows;
}

// Run fn(conn) inside ONE transaction. Commits if fn resolves, rolls back if it throws.
// conn.query(sql, params) resolves to [rows, fields] (or [ResultSetHeader] for writes).
async function withTransaction(fn, { isolation = 'REPEATABLE READ' } = {}) {
  const allowed = ['READ UNCOMMITTED', 'READ COMMITTED', 'REPEATABLE READ', 'SERIALIZABLE'];
  if (!allowed.includes(isolation)) throw new Error(`Bad isolation level "${isolation}"`);

  const conn = await pool.getConnection();
  try {
    await conn.query(`SET TRANSACTION ISOLATION LEVEL ${isolation}`);
    await conn.beginTransaction();
    const result = await fn(conn);
    await conn.commit();
    return result;
  } catch (err) {
    try { await conn.rollback(); } catch (_) { /* connection may already be gone */ }
    throw err;
  } finally {
    conn.release();
  }
}

module.exports = { pool, query, withTransaction };
