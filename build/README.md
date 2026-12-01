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

## Replication

Fragmentation decides which node initially loads a row. After that, every write is sent to **all** other nodes so all three databases hold the same value for that row. Reads are local and are never replicated.

| Operation | Endpoint | Behavior |
|---|---|---|
| Insert | `POST /replicate/records/insert` | Insert locally, forward to both peers; peer inserts with upsert so retries are safe. A duplicate `trip_id` returns `409`. |
| Update | `POST /replicate/records/update` | Update locally, forward the resulting full row to both peers so even a node missing that fragment gets it. |
| Delete | `POST /replicate/records/delete` | Delete locally, forward `{ trip_id }` to both peers. |
| Read | `GET /replicate/records/read?trip_id=...` | Read this node's local MySQL only. |

Peer requests carry `x-replica: 1` and the optional `x-replication-secret`, so a node only applies them and never forwards them again. Set the same `REPLICATION_SECRET` on all three nodes and fill in all three `URL_*` values. If a peer cannot be reached within `REPLICATION_TIMEOUT_MS`, the caller gets `502` with the list of failed nodes.

Because the initial dataset is still loaded per fragment, the three tables start with different row counts; replication keeps them in sync from the first insert/update/delete onward.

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