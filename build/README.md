## Project Files

| File | Description |
|---|---|
| `src/config.js` | Handles the environment variables and node configurations, including the node ID, port, database settings, and fragmentation rules. |
| `src/db.js` | Sets up the MySQL connection pool and provides a helper function for executing queries. |
| `src/server.js` | Contains the Express server and API routes, including the homepage, `/api/health`, `/api/trips`, and `/api/verify`. |
| `src/public/index.html` | Simple webpage that connects to the API and displays its data. |
| `scripts/load-data.js` | Reads the SQL dataset and loads only the records assigned to the current node. |
| `sql/common.sql` | Contains the `trips` table structure, which is the same across all three nodes. |
| `.env.example` | Template for the environment variables. Copy this file as `.env` and fill in your own database credentials. |

## Data Fragmentation

The dataset is divided among the three nodes based on the `trip_id`.

| Node | Number of Rows | Assigned Records |
|---|---:|---|
| `hera` (server0) | 500 | All records |
| `artemis` (server1) | 250 | Even `trip_id` values |
| `athena` (server2) | 250 | Odd `trip_id` values |

The fragmentation rule is defined in `src/config.js` through the `ownsRow()` function. The data loader also uses this function to determine which records should be inserted into each node. This way, we don't have to maintain the same logic in multiple places.

## Running Locally

First, install the required packages and create your own `.env` file:

```powershell
npm install
Copy-Item .env.example .env
```

Edit `.env` with your database credentials and other settings, then start the server:

```powershell
node src/server.js
```

Once the server is running, open <http://127.0.0.1:3000/>.

The `/api/health` endpoint can be accessed even without a MySQL connection. However, `/api/trips` and `/api/verify` require a working MySQL connection using the configured `DB_HOST` and `DB_PORT`.

**Note:** If you're running the application on your own laptop, `127.0.0.1:3306` refers to your laptop's MySQL server, not the MySQL server on our VM. Getting a database connection error is expected unless you've configured the connection to the VM.

## Checking the Data Distribution

You can check how many records will be assigned to each node without actually inserting anything into MySQL by using `--dry-run`:

```powershell
node scripts/load-data.js --node=hera --dry-run
node scripts/load-data.js --node=artemis --dry-run
node scripts/load-data.js --node=athena --dry-run
```

The expected results are 500 rows for Hera and 250 rows each for Artemis and Athena.

By default, the loader reads the dataset from:

```text
Dataset/V2 (500 rows)/trips_table.sql
```

If the dataset is stored somewhere else, you can specify its location using `--file=...`.
## Replication

Each node has the same tables: `trips`, `outbox` (to-do list), `replication_log` (receipt book) and `node_state` (switches). Full design notes and rationale are in `../REPLICATION-REVIEW.md`.

- **Write:** the local change and an `outbox` note are committed in ONE transaction, then the user gets "success". Shard writes target `hera`; hera writes target the owning shard.
- **Deliver:** a worker on every node sends pending notes oldest-first per target, stops at the first failure (keeps order) and retries with backoff. It also scans once on startup, which is the recovery trigger.
- **Receive:** `POST /internal/replicate` applies the row image and records the receipt in ONE transaction. Duplicates are ignored, and a receiver never creates a new outbox note.
- **Conflicts:** last-writer-wins on `(last_modified, last_origin)`. Deletes are tombstones (`is_deleted = 1`).
- **IDs:** inserts get IDs from disjoint per-node ranges (artemis even from 2,000,000, athena odd from 3,000,001, hera from 10,000,000).
- **Wrong node:** a write sent to a shard that doesn't own the row is forwarded to the owner, or to hera if the owner is unreachable (hera then queues a note for the owner).

### Setup on each node

```powershell
npm install
npm run init-schema        # creates/upgrades the tables; safe to re-run
npm run load-data -- --reset
```

Set `URL_HERA`, `URL_ARTEMIS`, `URL_ATHENA` (with ports) and the same `INTERNAL_TOKEN` on all three nodes.

### Endpoints

| Endpoint | Purpose |
|---|---|
| `POST /api/trips`, `PUT /api/trips/:id`, `DELETE /api/trips/:id` | User writes (any node). Optional `isolation` level. |
| `GET /api/trips/:id` | Read one trip; proxies to the owner/hera if not stored locally. |
| `GET /api/outbox?status=PENDING\|APPLIED\|ALL` | Inspect the outbox. |
| `GET/POST /api/node-state` | `block_inbound` (node looks down to peers) and `block_outbound` (pauses the worker). |
| `POST /api/replication/flush` | Run one delivery pass now. |
| `POST /internal/replicate`, `POST /internal/write` | Node-to-node only (needs `x-internal-token`). |

### Tests

With all three nodes running: `INTERNAL_TOKEN=... npm run test:replication -- --runs=3`. It covers shard→central, central→shard, forwarding, tombstones, duplicate delivery, the four Step 4 failure/recovery cases, ordering and concurrent same-row writes.

### Recovery

1. **Outbox retry (normal case):** a node that was down misses nothing the others sent: the senders keep notes `PENDING` and the worker retries until acknowledged. Receipts make replays harmless.
2. **Startup scan:** every node runs a delivery pass and a reconcile as soon as it starts.
3. **Reconcile (repair case):** `POST /api/recovery/reconcile` (optionally `{"full": true}`) pulls from the peers every row this node should hold and applies the newer versions with the same last-writer-wins rule. It repairs data lost despite acknowledged notes (crash, restore from backup). Shards pull from hera; hera pulls from both shards. It never creates outbox notes.
4. **Status:** `GET /api/recovery/status` shows pending notes per target, the failure switches and the last reconcile report.
5. **Users are shielded:** reads and writes sent to any node are served by the owner, or by hera if the owner is down; the owner catches up by recovery steps 1 to 3.

The recovery test needs direct DB access to simulate lost rows: set `TEST_DB_ATHENA_PORT` (and `TEST_DB_USER`, `TEST_DB_PASSWORD`, `DB_NAME`); otherwise that case is skipped.
