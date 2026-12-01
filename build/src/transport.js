// Node-to-node HTTP. Every internal call carries the shared token and a timeout.
const cfg = require('./config');

class PeerError extends Error {
  constructor(message, { status = 0, unreachable = false } = {}) {
    super(message);
    this.status = status;
    this.unreachable = unreachable; // true = no usable answer (network error, timeout, 503)
  }
}

async function post(node, path, body) {
  const base = cfg.peers[node];
  if (!base) throw new PeerError(`No URL configured for ${node}`, { unreachable: true });

  let res;
  try {
    res = await fetch(`${base}${path}`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', 'x-internal-token': cfg.internalToken },
      body: JSON.stringify(body),
      signal: AbortSignal.timeout(cfg.requestTimeoutMs),
    });
  } catch (err) {
    throw new PeerError(`${node} unreachable: ${err.cause?.code || err.message}`, { unreachable: true });
  }

  const data = await res.json().catch(() => ({}));
  if (!res.ok) {
    throw new PeerError(data.error || `${node} replied ${res.status}`, {
      status: res.status,
      unreachable: res.status >= 502,
    });
  }
  return data;
}

async function get(node, path) {
  const base = cfg.peers[node];
  if (!base) throw new PeerError(`No URL configured for ${node}`, { unreachable: true });
  try {
    const res = await fetch(`${base}${path}`, {
      headers: { 'x-internal-token': cfg.internalToken },
      signal: AbortSignal.timeout(cfg.requestTimeoutMs),
    });
    const data = await res.json().catch(() => ({}));
    if (res.status >= 502) throw new PeerError(data.error || `${node} replied ${res.status}`, { status: res.status, unreachable: true });
    return { status: res.status, data };
  } catch (err) {
    throw new PeerError(`${node} unreachable: ${err.cause?.code || err.message}`, { unreachable: true });
  }
}

module.exports = { post, get, PeerError };
