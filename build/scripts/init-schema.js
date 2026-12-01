// Applies sql/common.sql to THIS node's database and upgrades an existing trips table
// (adds last_modified / last_origin / is_deleted if they are missing). Safe to re-run.
const fs = require('fs');
const path = require('path');
const cfg = require('../src/config');
const { query, pool } = require('../src/db');

const NEW_COLUMNS = [
  ['last_modified', 'BIGINT UNSIGNED NOT NULL DEFAULT 0'],
  ['last_origin', "VARCHAR(16) NOT NULL DEFAULT 'seed'"],
  ['is_deleted', 'TINYINT(1) NOT NULL DEFAULT 0'],
];

async function main() {
  const sql = fs.readFileSync(path.resolve(__dirname, '..', 'sql', 'common.sql'), 'utf8');
  const statements = sql
    .split(/;\s*$/m)
    .map((s) => s.trim())
    .filter((s) => s && !/^(CREATE DATABASE|USE)\b/i.test(s)); // the DB already exists (DB_NAME)

  for (const stmt of statements) await query(stmt);

  const have = new Set((await query(
    'SELECT COLUMN_NAME FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?',
    ['trips']
  )).map((r) => r.COLUMN_NAME));

  for (const [name, def] of NEW_COLUMNS) {
    if (!have.has(name)) {
      await query(`ALTER TABLE trips ADD COLUMN ${name} ${def}`);
      console.log(`[${cfg.nodeId}] added trips.${name}`);
    }
  }

  const tables = (await query('SHOW TABLES')).map((r) => Object.values(r)[0]);
  console.log(`[${cfg.nodeId}] tables: ${tables.join(', ')}`);
}

main()
  .catch((e) => { console.error(`[${cfg.nodeId}] ${e.message}`); process.exitCode = 1; })
  .finally(() => pool.end());
