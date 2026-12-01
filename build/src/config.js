require('dotenv').config();

// Define the valid node identifiers
const VALID_NODES = ['hera', 'artemis', 'athena'];

// Get the current node ID, defaulting to hera
const nodeId = process.env.NODE_ID || 'hera';

// Validate the configured node ID
if (!VALID_NODES.includes(nodeId)) {
  throw new Error(`Invalid NODE_ID "${nodeId}". Use one of: ${VALID_NODES.join(', ')}`);
}

// Assign roles to each node
const ROLES = { hera: 'central', artemis: 'shard', athena: 'shard' };

// Default application ports for each node
const DEFAULT_PORTS = { hera: 3000, artemis: 3001, athena: 3002 };

// Descriptive labels for each node's data fragment
const LABELS = {
  hera: 'all trip_ids (coordinator)',
  artemis: 'even trip_id',
  athena: 'odd trip_id',
};

// Determine which shard owns a trip_id
function ownerOf(tripId) {
  return Number(tripId) % 2 === 0 ? 'artemis' : 'athena';
}

// Check if a node owns a particular record
function ownsRow(node, tripId) {
  if (node === 'hera') return true;

  const odd = Math.abs(Number(tripId)) % 2 === 1;
  return node === 'artemis' ? !odd : odd;
}

// Turn "1.2.3.4", "1.2.3.4:3001" or "http://1.2.3.4:3001" into a full base URL
function normalizeUrl(raw, node) {
  if (!raw || raw.startsWith('<')) return null;
  let url = raw.trim().replace(/\/+$/, '');
  if (!/^https?:\/\//.test(url)) url = `http://${url}`;
  if (!/:\d+$/.test(url)) url += `:${DEFAULT_PORTS[node]}`;
  return url;
}

// Insert IDs are allocated per node from disjoint ranges so three independent
// nodes never hand out the same trip_id. Shards keep their parity.
//   artemis: even, from 2,000,000 | athena: odd, from 3,000,001 | hera: any, from 10,000,000
const ID_ALLOCATION = {
  hera: { start: 10000000, step: 1 },
  artemis: { start: 2000000, step: 2 },
  athena: { start: 3000001, step: 2 },
};

// Export node configuration and helper functions
module.exports = {
  nodeId,
  role: ROLES[nodeId],
  port: Number(process.env.PORT || DEFAULT_PORTS[nodeId]),
  fragment: LABELS[nodeId],

  // URLs of the other nodes (full base URLs, with port)
  peers: {
    hera: normalizeUrl(process.env.URL_HERA, 'hera'),
    artemis: normalizeUrl(process.env.URL_ARTEMIS, 'artemis'),
    athena: normalizeUrl(process.env.URL_ATHENA, 'athena'),
  },

  // Replication settings
  internalToken: process.env.INTERNAL_TOKEN || 'dev-token',
  workerIntervalMs: Number(process.env.WORKER_INTERVAL_MS || 3000),
  requestTimeoutMs: Number(process.env.REQUEST_TIMEOUT_MS || 3000),
  idAllocation: ID_ALLOCATION[nodeId],

  // Database connection settings
  db: {
    host: process.env.DB_HOST,
    port: Number(process.env.DB_PORT),
    user: process.env.DB_USER,
    password: process.env.DB_PASSWORD,
    database: process.env.DB_NAME,
  },

  ownerOf,
  ownsRow,
};