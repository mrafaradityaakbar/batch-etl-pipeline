-- Separate database for the integration tests, so they never touch real data.
CREATE DATABASE warehouse_test;
\connect warehouse_test
\i /docker-entrypoint-initdb.d/01_schemas.sql
