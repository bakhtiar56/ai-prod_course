-- Runs once, on first start of an empty Postgres volume.
-- `harness` (application DB) is created by POSTGRES_DB; Temporal creates its own DBs.
CREATE DATABASE registry;
