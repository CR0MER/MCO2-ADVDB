CREATE DATABASE IF NOT EXISTS stadvdb_mco2 CHARACTER SET utf8mb4;
USE stadvdb_mco2;

CREATE TABLE IF NOT EXISTS trips (
  trip_id                   INT UNSIGNED NOT NULL AUTO_INCREMENT,
  vendor_name               VARCHAR(100) NOT NULL,
  tpep_pickup_datetime      DATETIME NOT NULL,
  tpep_dropoff_datetime     DATETIME NOT NULL,
  trip_distance             DOUBLE NOT NULL,
  total_amount              DECIMAL(10,2) NOT NULL,
  PRIMARY KEY (trip_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;