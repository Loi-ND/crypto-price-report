CREATE SCHEMA raw;

CREATE TABLE IF NOT EXISTS raw.raw_data (
	crypto_type VARCHAR(20),
	usd REAL,
	usd_24h_change DOUBLE PRECISION,
	last_updated_at INTEGER,
	time_update TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS raw.raw_data_stg (
	crypto_type VARCHAR(20),
	usd REAL,
	usd_24h_change DOUBLE PRECISION,
	last_updated_at INTEGER,
	time_update TIMESTAMPTZ
);

MERGE INTO raw.raw_data rd USING raw.raw_data_stg rds
ON date_trunc('hour', rd.time_update) = date_trunc('hour', rds.time_update) and rd.crypto_type = rds.crypto_type
WHEN NOT MATCHED THEN
	INSERT (crypto_type, usd, usd_24h_change, last_updated_at, time_update)
	VALUES (rds.crypto_type, rds.usd, rds.usd_24h_change, rds.last_updated_at, rds.time_update);

TRUNCATE TABLE raw.raw_data_stg;
TRUNCATE TABLE raw.raw_data;
SELECT * FROM raw.raw_data_stg;
SELECT * FROM raw.raw_data;