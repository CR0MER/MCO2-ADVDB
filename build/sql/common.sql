CREATE DATABASE IF NOT EXISTS stadvdb_mco2 CHARACTER SET utf8mb4;
USE stadvdb_mco2;

-- The real data table. Identical on all three nodes.
-- last_modified / last_origin / is_deleted support last-writer-wins conflict
-- resolution and tombstone deletes (see REPLICATION-REVIEW.md).
CREATE TABLE IF NOT EXISTS trips (
  trip_id                   INT UNSIGNED NOT NULL AUTO_INCREMENT,
  vendor_name               VARCHAR(100) NOT NULL,
  tpep_pickup_datetime      DATETIME NOT NULL,
  tpep_dropoff_datetime     DATETIME NOT NULL,
  trip_distance             DOUBLE NOT NULL,
  total_amount              DECIMAL(10,2) NOT NULL,
  last_modified             BIGINT UNSIGNED NOT NULL DEFAULT 0,
  last_origin               VARCHAR(16) NOT NULL DEFAULT 'seed',
  is_deleted                TINYINT(1) NOT NULL DEFAULT 0,
  PRIMARY KEY (trip_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- To-do list: "I still need to tell another node about this write".
-- Written in the same transaction as the local change to trips.
CREATE TABLE IF NOT EXISTS outbox (
  note_id       BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  origin_node   VARCHAR(16) NOT NULL,
  operation     ENUM('insert','update','delete') NOT NULL,
  trip_id       INT UNSIGNED NOT NULL,
  payload       JSON NOT NULL,
  target_node   VARCHAR(16) NOT NULL,
  status        ENUM('PENDING','APPLIED') NOT NULL DEFAULT 'PENDING',
  attempts      INT NOT NULL DEFAULT 0,
  last_error    VARCHAR(255) NULL,
  created_at    TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
  applied_at    TIMESTAMP NULL,
  PRIMARY KEY (note_id),
  KEY idx_pending (status, target_node, note_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Receipt book: "I already applied this note, don't do it twice".
-- Keyed by (origin_node, note_id) because every node numbers its own notes.
CREATE TABLE IF NOT EXISTS replication_log (
  origin_node   VARCHAR(16) NOT NULL,
  note_id       BIGINT UNSIGNED NOT NULL,
  applied_at    TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (origin_node, note_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Switch board: block_outbound, block_inbound, next_id.
CREATE TABLE IF NOT EXISTS node_state (
  name          VARCHAR(50) NOT NULL,
  value         VARCHAR(50) NOT NULL,
  PRIMARY KEY (name)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

INSERT IGNORE INTO node_state (name, value) VALUES ('block_outbound', '0'), ('block_inbound', '0');
