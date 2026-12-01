// This is the web server for one node
const express = require('express');
const path = require('path');
const cfg = require('./config');
const db = require('./db');
const replicationRoutes = require('./routes/replication');

const app = express();
app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));
app.use('/replicate', replicationRoutes);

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
app.get('/api/trips', async (req, res, next) => {
  try {
    const limit = Math.min(Number(req.query.limit) || 10, 100);
    const rows = await db.query(`SELECT * 
                                 FROM trips ORDER BY trip_id LIMIT ?`, [limit]);

    res.json({ node: cfg.nodeId, rows });

  } catch (err) {
    next(err);
  }
});

// Count and total, used to prove the fragments add up
app.get('/api/verify', async (req, res, next) => {
  try {

    const [r] = await db.query(
      `SELECT COUNT(*) AS row_count, COALESCE(SUM(total_amount),0) AS total_amount 
       FROM trips`
    );

    res.json({ node: cfg.nodeId, rows: r.row_count, total_amount: r.total_amount });

  } catch (err) {
    next(err);
  }
});

// Catch errors and return JSON instead of crashing
app.use((err, req, res, next) => {
  console.error(`[${cfg.nodeId}]`, err.message);
  res.status(err.status || 500).json({ error: err.message, node: cfg.nodeId });
});

app.listen(cfg.port, () => {
  console.log(`[${cfg.nodeId}] role=${cfg.role} fragment=${cfg.fragment} listening on :${cfg.port}`);
});