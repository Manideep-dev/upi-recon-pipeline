-- Runs once, the first time the Postgres volume is created.
-- The "airflow" database (Airflow metadata) is created by POSTGRES_DB.
-- The "recon" database is the serving DB for gold tables and the FastAPI layer.
CREATE DATABASE recon;
