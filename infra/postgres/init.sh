#!/bin/bash
set -euo pipefail

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
  CREATE EXTENSION IF NOT EXISTS vector;

  -- Least-privilege roles
  CREATE ROLE cdc WITH LOGIN REPLICATION PASSWORD '${CDC_PASSWORD}';
  CREATE ROLE ingest WITH LOGIN PASSWORD '${INGEST_DB_PASSWORD}';
  CREATE ROLE agent_app WITH LOGIN PASSWORD '${APP_DB_PASSWORD}';
  CREATE ROLE airflow WITH LOGIN PASSWORD '${AIRFLOW_DB_PASSWORD}';
  CREATE ROLE litellm WITH LOGIN PASSWORD '${LITELLM_DB_PASSWORD}';
  CREATE ROLE langfuse WITH LOGIN PASSWORD '${LANGFUSE_DB_PASSWORD}';
  CREATE ROLE agent_state WITH LOGIN PASSWORD '${AGENT_DB_PASSWORD}';

  -- Databases
  CREATE DATABASE capstone;
  CREATE DATABASE airflow OWNER airflow;
  CREATE DATABASE litellm OWNER litellm;
  CREATE DATABASE langfuse OWNER langfuse;
  CREATE DATABASE agent OWNER agent_state;
EOSQL

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "capstone" <<-EOSQL
  CREATE EXTENSION IF NOT EXISTS vector;

  CREATE SCHEMA IF NOT EXISTS crm;
  CREATE SCHEMA IF NOT EXISTS erp;
  CREATE SCHEMA IF NOT EXISTS serving;

  CREATE TABLE IF NOT EXISTS crm.accounts (
    id TEXT PRIMARY KEY,
    display_name TEXT NOT NULL,
    region TEXT NOT NULL,
    segment TEXT NOT NULL CHECK (segment IN ('sme', 'mid', 'enterprise')),
    status TEXT NOT NULL CHECK (status IN ('active', 'paused', 'pending')),
    credit_vnd BIGINT NOT NULL CHECK (credit_vnd >= 0),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
  );

  CREATE TABLE IF NOT EXISTS erp.orders (
    id TEXT PRIMARY KEY,
    account_id TEXT NOT NULL REFERENCES crm.accounts(id) ON DELETE CASCADE,
    amount_vnd BIGINT NOT NULL CHECK (amount_vnd >= 0),
    status TEXT NOT NULL CHECK (status IN ('draft', 'confirmed', 'paid')),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
  );

  CREATE TABLE IF NOT EXISTS erp.credit_requests (
    id TEXT PRIMARY KEY,
    account_id TEXT NOT NULL REFERENCES crm.accounts(id) ON DELETE CASCADE,
    requested_vnd BIGINT NOT NULL CHECK (requested_vnd > 0),
    reason TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('submitted', 'approved', 'rejected')),
    idempotency_key TEXT UNIQUE NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
  );

  CREATE TABLE IF NOT EXISTS serving.account_features (
    account_id TEXT PRIMARY KEY,
    display_name TEXT NOT NULL,
    region TEXT NOT NULL,
    segment TEXT NOT NULL,
    status TEXT NOT NULL,
    credit_vnd BIGINT NOT NULL,
    confirmed_order_count INTEGER NOT NULL DEFAULT 0,
    confirmed_total_vnd BIGINT NOT NULL DEFAULT 0,
    open_credit_requests INTEGER NOT NULL DEFAULT 0,
    gold_version INTEGER NOT NULL DEFAULT 0,
    published_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
  );

  -- Full replica identity for clean Debezium CDC deletes
  ALTER TABLE crm.accounts REPLICA IDENTITY FULL;
  ALTER TABLE erp.orders REPLICA IDENTITY FULL;
  ALTER TABLE erp.credit_requests REPLICA IDENTITY FULL;

  -- Publication for Debezium
  CREATE PUBLICATION day28_publication FOR TABLE
    crm.accounts,
    erp.orders,
    erp.credit_requests;

  -- Permissions: cdc (read-only on source schemas)
  GRANT CONNECT ON DATABASE capstone TO cdc;
  GRANT USAGE ON SCHEMA crm, erp TO cdc;
  GRANT SELECT ON ALL TABLES IN SCHEMA crm, erp TO cdc;

  -- Permissions: ingest (write serving.*)
  GRANT CONNECT ON DATABASE capstone TO ingest;
  GRANT USAGE, CREATE ON SCHEMA serving TO ingest;
  GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA serving TO ingest;
  GRANT USAGE ON SCHEMA crm, erp TO ingest;
  GRANT SELECT ON ALL TABLES IN SCHEMA crm, erp TO ingest;

  -- Permissions: agent_app (read CRM/ERP/serving, INSERT ONLY on erp.credit_requests)
  GRANT CONNECT ON DATABASE capstone TO agent_app;
  GRANT USAGE ON SCHEMA crm, erp, serving TO agent_app;
  GRANT SELECT ON crm.accounts, erp.orders, erp.credit_requests, serving.account_features TO agent_app;
  GRANT INSERT ON erp.credit_requests TO agent_app;
EOSQL
