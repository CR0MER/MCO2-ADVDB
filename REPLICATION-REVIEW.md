# Replication Plan Review

Review of the replication plan (outbox + delivery worker + receipt log). The core design is sound: a transactional outbox on the sender and an idempotent receiver with a receipt log. Recovery follows from that design, so no crash detector is needed. The changes below should be made before building it.

## Changes to the plan

1. **Note IDs must be unique across nodes.**
   - Each node has its own auto-increment `outbox`, so artemis and athena can both create "note #10", and hera's receipt log would treat the second as a duplicate.
   - Key notes and receipts by `(origin_node, note_id)`, or use UUIDs.

2. **Deliver notes in order, per target.**
   - If note #10 (update 503) fails and #11 (delete 503) succeeds, the nodes end up in the wrong state.
   - The worker sends oldest-first per target and stops at the first failure for that target.

3. **Concurrent writes to the same row need conflict handling** (spec Step 3, Case 3).
   - If hera and athena both update trip 503 at the same moment, each applies the other's change over its own. The nodes swap values and stay different.
   - Use last-writer-wins on `(last_modified, origin_node)`. The receiver applies a change only if it is newer than the row it has.
   - This needs a `last_modified` column on `trips`.
   - Deletes need a tombstone, or a late update can bring a deleted row back.

4. **Make the receiver idempotent in its own right.**
   - Notes carry the full row image, not a delta.
   - Insert becomes `INSERT ... ON DUPLICATE KEY UPDATE`, and deleting a missing row counts as success.
   - Replay stays safe even if the receipt log and the data ever disagree.

5. **Insert IDs collide as the plan stands.**
   - Three independent `AUTO_INCREMENT` counters hand out the same ID.
   - Allocate IDs without coordination: artemis allocates even IDs and athena allocates odd IDs from separate ranges (for example from 1,000,000). Hera allocates from its own higher range.
   - The UI never asks the user for an ID on insert.

6. **Don't reject writes sent to the wrong node. Forward them.**
   - Forwarding gives data transparency, which the spec asks about.
   - It also answers Step 4's "how are users shielded from node failure?". If the owning shard is down, the write goes to hera, which holds every row. Hera applies it and queues a note for the owner.
   - Rejecting makes the web app go down along with a node.

7. **The `node_state` flag must block both sides.**
   - The plan only pauses the worker (sending side).
   - Step 4 Cases 1 and 3 mean "the write to the target fails". Add `block_inbound`, which makes the receiver return 503, alongside `block_outbound` for the worker.

8. **Smaller safety points.**
   - The worker needs an "already running" guard so ticks don't overlap, plus a fetch timeout and a retry backoff.
   - `/internal/replicate` needs a shared-secret header.
   - `URL_*` in `.env.example` must be full URLs with port, such as `http://ip:3001`.

## Files to change or add

| File | Change |
|---|---|
| `build/sql/common.sql` | Add `outbox`, `replication_log` (PK `origin_node, note_id`) and `node_state`. Add `last_modified` and a tombstone to `trips`. |
| `build/src/db.js` | Add `withTransaction(fn)`. The current `query()` can't do the atomic "change plus outbox note" write. |
| `build/src/config.js` | Add peer URL normalization, the internal token, the worker interval and the ID range per node. |
| `build/src/replication.js` (new) | `enqueue()`, `applyEvent()` for the receiver, and the `startWorker()` delivery loop. |
| `build/src/server.js` | Add `POST`/`PUT`/`DELETE /api/trips`, `POST /internal/replicate`, `GET /api/outbox` and `GET`/`POST /api/node-state`. Call `startWorker()` on listen. |
| `build/src/public/index.html` | UI for writes, outbox status and failure toggles. |
| `build/.env.example` | Add `INTERNAL_TOKEN` and the full URL format. |
| `build/scripts/` | Test scripts for Steps 3 to 5, later. |

## Notes

- **Step 3 isolation level** is a separate piece. It needs an endpoint that runs a transaction with a chosen isolation level and an artificial delay, so overlapping transactions can be shown. Add it after replication works.
- **Checkpoint 12A gate:** `CREATE TABLE IF NOT EXISTS` means the data doesn't need reloading. Fix the receipt-log key and the `trips` columns before handing `common.sql` to Member 2, since changing them later means altering live tables on all three nodes.
- **Loader:** `scripts/load-data.js --reset` only clears `trips`. It should also clear `outbox` and `replication_log`, and bulk loads must not create outbox notes.
