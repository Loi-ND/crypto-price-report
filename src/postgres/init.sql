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


CREATE SCHEMA dwh;

CREATE TABLE IF NOT EXISTS dwh.final_table(
	crypto_type VARCHAR(20),
	usd REAL,
	date DATE
);

MERGE INTO dwh.final_table ft USING
(
	SELECT DISTINCT ON (rd.crypto_type)
    rd.crypto_type,
    rd.usd,
    DATE(to_timestamp(rd.last_updated_at)) AS date
	FROM raw.raw_data rd
	ORDER BY rd.crypto_type, rd.last_updated_at DESC
) rd
ON ft.crypto_type = rd.crypto_type AND ft.date = rd.date
WHEN NOT MATCHED THEN
	INSERT (crypto_type, usd, date) VALUES (rd.crypto_type, rd.usd, rd.date);

MERGE INTO raw.raw_data rd USING raw.raw_data_stg rds
ON date_trunc('hour', rd.time_update) = date_trunc('hour', rds.time_update) and rd.crypto_type = rds.crypto_type
WHEN NOT MATCHED THEN
	INSERT (crypto_type, usd, usd_24h_change, last_updated_at, time_update)
	VALUES (rds.crypto_type, rds.usd, rds.usd_24h_change, rds.last_updated_at, rds.time_update);

TRUNCATE TABLE raw.raw_data_stg;
TRUNCATE TABLE raw.raw_data;
SELECT * FROM raw.raw_data_stg;
SELECT * FROM raw.raw_data;