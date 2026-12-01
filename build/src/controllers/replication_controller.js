const cfg = require('../config');
const db = require('../db');

const REPLICA_HEADER = 'x-replica';
const SECRET_HEADER = 'x-replication-secret';

const TRIP_COLUMNS = [
  'vendor_name',
  'tpep_pickup_datetime',
  'tpep_dropoff_datetime',
  'trip_distance',
  'total_amount',
];
const NUMERIC_COLUMNS = ['trip_distance', 'total_amount'];
const DATETIME_COLUMNS = ['tpep_pickup_datetime', 'tpep_dropoff_datetime'];

function parseTripId(value) {
  if (value === null || value === undefined || String(value).trim() === '') return null;
  const n = Number(value);
  return Number.isSafeInteger(n) && n >= 0 ? n : null;
}

function normalizeBody(body) {
  return body && typeof body === 'object' && !Array.isArray(body) ? body : {};
}

function pickFields(body, keys) {
  const fields = {};
  for (const key of keys) {
    if (Object.prototype.hasOwnProperty.call(body, key)) fields[key] = body[key];
  }
  return fields;
}

function isDateTime(value) {
  return typeof value === 'string' && /^\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}(\.\d+)?$/.test(value);
}

function validateFields(fields, requireAll) {
  const errors = [];

  if (requireAll || Object.prototype.hasOwnProperty.call(fields, 'trip_id')) {
    if (parseTripId(fields.trip_id) === null) {
      errors.push('trip_id is required and must be a non-negative integer');
    } else {
      fields.trip_id = parseTripId(fields.trip_id);
    }
  }

  if (requireAll || Object.prototype.hasOwnProperty.call(fields, 'vendor_name')) {
    if (typeof fields.vendor_name !== 'string' || fields.vendor_name.trim() === '') {
      errors.push('vendor_name is required and must be a non-empty string');
    }
  }

  for (const column of DATETIME_COLUMNS) {
    if ((requireAll || Object.prototype.hasOwnProperty.call(fields, column)) && !isDateTime(fields[column])) {
      errors.push(`${column} must be a datetime string`);
    }
  }

  for (const column of NUMERIC_COLUMNS) {
    if (requireAll || Object.prototype.hasOwnProperty.call(fields, column)) {
      const value = Number(fields[column]);
      if (String(fields[column]).trim() === '' || !Number.isFinite(value)) {
        errors.push(`${column} must be a finite number`);
      } else {
        fields[column] = value;
      }
    }
  }

  return errors;
}

function isReplicaRequest(req) {
  if (req.get(REPLICA_HEADER) !== '1') return false;
  if (cfg.replicationSecret && req.get(SECRET_HEADER) !== cfg.replicationSecret) {
    const err = new Error('Invalid replication secret');
    err.status = 403;
    throw err;
  }
  return true;
}

function normalizeUrl(url) {
  if (!url) return null;
  const trimmed = String(url).trim().replace(/\/+$/, '');
  if (!trimmed) return null;
  return /^https?:\/\//i.test(trimmed) ? trimmed : `http://${trimmed}`;
}

async function applyInsert(row, replica) {
  return db.createTransaction(async (conn) => {
    const columns = Object.keys(row);
    const sql = replica
      ? `INSERT INTO trips SET ? ON DUPLICATE KEY UPDATE ${columns.map((column) => `${column} = ?`).join(', ')}`
      : 'INSERT INTO trips SET ?';
    const params = replica ? [row, ...columns.map((column) => row[column])] : [row];

    try {
      const [result] = await conn.query(sql, params);
      return { applied: result.affectedRows > 0, duplicate: false };
    } catch (err) {
      if (err.code === 'ER_DUP_ENTRY') return { applied: false, duplicate: true };
      throw err;
    }
  });
}

async function applyUpdate(tripId, fields) {
  return db.createTransaction(async (conn) => {
    const [result] = await conn.query('UPDATE trips SET ? WHERE trip_id = ?', [fields, tripId]);
    return result.affectedRows > 0;
  });
}

async function applyDelete(tripId) {
  return db.createTransaction(async (conn) => {
    const [result] = await conn.query('DELETE FROM trips WHERE trip_id = ?', [tripId]);
    return result.affectedRows > 0;
  });
}

async function findRecord(tripId) {
  const rows = await db.query('SELECT * FROM trips WHERE trip_id = ?', [tripId]);
  return rows[0] || null;
}

async function sendReplica(op, payload, nodeId) {
  const base = normalizeUrl(cfg.peers[nodeId]);
  if (!base) {
    return { id: nodeId, ok: false, status: 0, error: `No URL configured for ${nodeId}` };
  }

  try {
    const res = await fetch(`${base}/replicate/records/${op}`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        [REPLICA_HEADER]: '1',
        ...(cfg.replicationSecret ? { [SECRET_HEADER]: cfg.replicationSecret } : {}),
      },
      body: JSON.stringify(payload),
      signal: AbortSignal.timeout(cfg.replicationTimeoutMs),
    });
    return { id: nodeId, ok: res.ok, status: res.status };
  } catch (err) {
    return { id: nodeId, ok: false, status: 0, error: err.message };
  }
}

async function fanOut(op, payload) {
  const peers = cfg.nodes.filter((id) => id !== cfg.nodeId);
  return Promise.all(peers.map((id) => sendReplica(op, payload, id)));
}

function replicationFailure(results) {
  const failed = results.filter((result) => !result.ok && result.status !== 404);
  return failed.length ? { error: 'Replication failed', failed } : null;
}

function respondWithError(res, err) {
  console.error(err);
  res.status(err.status || 500).json({ error: err.message });
}

const replicationController = {
  insertRecord: async (req, res) => {
    try {
      const replica = isReplicaRequest(req);
      const row = pickFields(normalizeBody(req.body), ['trip_id', ...TRIP_COLUMNS]);
      const errors = validateFields(row, true);
      if (errors.length) return res.status(400).json({ error: errors.join('; ') });

      const local = await applyInsert(row, replica);
      if (replica) {
        return res.json({ message: 'replicated', inserted: local.applied });
      }
      if (local.duplicate) {
        return res.status(409).json({ error: 'trip_id already exists' });
      }

      const results = await fanOut('insert', row);
      const failure = replicationFailure(results);
      if (failure) return res.status(502).json(failure);

      res.status(201).json({ message: 'Trip inserted', replicatedTo: results.map((result) => result.id) });
    } catch (err) {
      respondWithError(res, err);
    }
  },

  updateRecord: async (req, res) => {
    try {
      const replica = isReplicaRequest(req);
      const body = normalizeBody(req.body);
      const tripId = parseTripId(body.trip_id);
      if (tripId === null) {
        return res.status(400).json({ error: 'trip_id is required and must be an integer' });
      }

      const fields = pickFields(body, TRIP_COLUMNS);
      if (Object.keys(fields).length === 0) {
        return res.status(400).json({ error: 'No fields to update' });
      }
      const errors = validateFields(fields, false);
      if (errors.length) return res.status(400).json({ error: errors.join('; ') });

      if (replica && body.full === true) {
        const row = pickFields(body, ['trip_id', ...TRIP_COLUMNS]);
        const rowErrors = validateFields(row, true);
        if (rowErrors.length) return res.status(400).json({ error: rowErrors.join('; ') });
        const applied = await applyInsert(row, true);
        return applied.applied
          ? res.json({ message: 'replicated' })
          : res.status(500).json({ error: 'Replication failed' });
      }

      const localMatched = await applyUpdate(tripId, fields);
      if (replica) {
        return localMatched
          ? res.json({ message: 'replicated' })
          : res.status(404).json({ error: 'Trip not found' });
      }

      const sourceRow = localMatched ? await findRecord(tripId) : null;
      const payload = sourceRow ? { ...sourceRow, full: true } : { trip_id: tripId, ...fields };
      const results = await fanOut('update', payload);
      const failure = replicationFailure(results);
      if (failure) return res.status(502).json(failure);

      const matched = localMatched || results.some((result) => result.status === 200);
      if (!matched) return res.status(404).json({ error: 'Trip not found' });

      res.json({ message: 'Trip updated', replicatedTo: results.map((result) => result.id) });
    } catch (err) {
      respondWithError(res, err);
    }
  },

  deleteRecord: async (req, res) => {
    try {
      const replica = isReplicaRequest(req);
      const tripId = parseTripId(normalizeBody(req.body).trip_id);
      if (tripId === null) {
        return res.status(400).json({ error: 'trip_id is required and must be an integer' });
      }

      const localDeleted = await applyDelete(tripId);
      if (replica) {
        return localDeleted
          ? res.json({ message: 'replicated' })
          : res.status(404).json({ error: 'Trip not found' });
      }

      const results = await fanOut('delete', { trip_id: tripId });
      const failure = replicationFailure(results);
      if (failure) return res.status(502).json(failure);

      const deleted = localDeleted || results.some((result) => result.status === 200);
      if (!deleted) return res.status(404).json({ error: 'Trip not found' });

      res.json({ message: 'Trip deleted', replicatedTo: results.map((result) => result.id) });
    } catch (err) {
      respondWithError(res, err);
    }
  },

  readRecord: async (req, res) => {
    try {
      const tripId = parseTripId(req.query.trip_id ?? req.params.trip_id);
      if (tripId === null) {
        return res.status(400).json({ error: 'trip_id is required and must be an integer' });
      }

      const row = await findRecord(tripId);
      if (!row) return res.status(404).json({ error: 'Trip not found' });

      res.json(row);
    } catch (err) {
      respondWithError(res, err);
    }
  },
};

module.exports = replicationController;
