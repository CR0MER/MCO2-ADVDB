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
});

// A tiny helper to run SQL and give back just the rows
async function query(sql, params = []) {
  const [rows] = await pool.query(sql, params);
  return rows;
}

async function createTransaction(work) {
  const conn = await pool.getConnection();
  try {
    await conn.beginTransaction();
    const result = await work(conn);
    await conn.commit();
    return result;
  } catch (err) {
    await conn.rollback();
    throw err;
  } finally {
    conn.release();
  }
};

module.exports = { createTransaction, pool, query };