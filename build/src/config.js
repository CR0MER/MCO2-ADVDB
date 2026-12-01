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

// Export node configuration and helper functions
module.exports = {
  nodeId,
  nodes: VALID_NODES,
  role: ROLES[nodeId],
  port: Number(process.env.PORT || DEFAULT_PORTS[nodeId]),
  fragment: LABELS[nodeId],

  // URLs of the other nodes
  peers: {
    hera: process.env.URL_HERA,
    artemis: process.env.URL_ARTEMIS,
    athena: process.env.URL_ATHENA,
  },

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