#!/bin/bash
# Khởi tạo Postgres (chỉ chạy khi volume rỗng). Mật khẩu lấy từ biến môi trường, truyền vào psql bằng -v
# (không nằm trong file này, không in ra log).
set -euo pipefail

psql_admin() {
  psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" "$@"
}

# ---------- Vai trò tối thiểu quyền + các database ----------
psql_admin --dbname postgres \
  -v cdc_pw="$CDC_PASSWORD" -v ingest_pw="$INGEST_DB_PASSWORD" -v app_pw="$APP_DB_PASSWORD" \
  -v airflow_pw="$AIRFLOW_DB_PASSWORD" -v litellm_pw="$LITELLM_DB_PASSWORD" \
  -v langfuse_pw="$LANGFUSE_DB_PASSWORD" -v agent_pw="$AGENT_DB_PASSWORD" <<'SQL'
CREATE ROLE cdc         LOGIN REPLICATION PASSWORD :'cdc_pw';
CREATE ROLE ingest      LOGIN PASSWORD :'ingest_pw';
CREATE ROLE agent_app   LOGIN PASSWORD :'app_pw';
CREATE ROLE airflow     LOGIN PASSWORD :'airflow_pw';
CREATE ROLE litellm     LOGIN PASSWORD :'litellm_pw';
CREATE ROLE langfuse    LOGIN PASSWORD :'langfuse_pw';
CREATE ROLE agent_state LOGIN PASSWORD :'agent_pw';

CREATE DATABASE capstone;
CREATE DATABASE airflow  OWNER airflow;
CREATE DATABASE litellm  OWNER litellm;
CREATE DATABASE langfuse OWNER langfuse;
CREATE DATABASE agent    OWNER agent_state;

REVOKE ALL ON DATABASE capstone FROM PUBLIC;
GRANT CONNECT ON DATABASE capstone TO cdc, ingest, agent_app;
SQL

# ---------- Schema nguồn CRM/ERP + serving trong db capstone ----------
psql_admin --dbname capstone <<'SQL'
CREATE EXTENSION IF NOT EXISTS vector;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;

CREATE SCHEMA crm;
CREATE SCHEMA erp;
CREATE SCHEMA serving;

CREATE TABLE crm.accounts (
  id            text PRIMARY KEY CHECK (id ~ '^C-[0-9]+$'),
  display_name  text NOT NULL,
  region        text NOT NULL,
  segment       text NOT NULL CHECK (segment IN ('sme','mid','enterprise')),
  status        text NOT NULL CHECK (status IN ('active','paused','pending')),
  credit_vnd    bigint NOT NULL CHECK (credit_vnd >= 0),
  updated_at    timestamptz NOT NULL DEFAULT now()
);
-- Lưu ý: trần hạn mức theo phân khúc KHÔNG đặt thành CHECK ở nguồn:
-- data contract ở Silver phải bắt được dòng vượt trần (case giảng viên tiêm vào).

CREATE TABLE erp.orders (
  id          text PRIMARY KEY CHECK (id ~ '^O-[0-9]+$'),
  account_id  text NOT NULL REFERENCES crm.accounts(id) ON DELETE CASCADE,
  amount_vnd  bigint NOT NULL CHECK (amount_vnd >= 0),
  status      text NOT NULL CHECK (status IN ('draft','confirmed','paid')),
  updated_at  timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX ON erp.orders (account_id);

CREATE TABLE erp.credit_requests (
  id               text PRIMARY KEY CHECK (id ~ '^R-[0-9]+$'),
  account_id       text NOT NULL REFERENCES crm.accounts(id) ON DELETE CASCADE,
  requested_vnd    bigint NOT NULL CHECK (requested_vnd > 0),
  reason           text NOT NULL,
  status           text NOT NULL CHECK (status IN ('submitted','approved','rejected')),
  idempotency_key  text NOT NULL UNIQUE CHECK (length(idempotency_key) BETWEEN 8 AND 80),
  updated_at       timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX ON erp.credit_requests (account_id);

-- Debezium: sự kiện update/delete mang đủ cột cũ
ALTER TABLE crm.accounts        REPLICA IDENTITY FULL;
ALTER TABLE erp.orders          REPLICA IDENTITY FULL;
ALTER TABLE erp.credit_requests REPLICA IDENTITY FULL;
CREATE PUBLICATION day28_publication FOR TABLE crm.accounts, erp.orders, erp.credit_requests;

CREATE TABLE serving.account_features (
  account_id           text PRIMARY KEY,
  display_name         text NOT NULL,
  region               text NOT NULL,
  segment              text NOT NULL,
  status               text NOT NULL,
  credit_vnd           bigint NOT NULL,
  confirmed_orders     integer NOT NULL,
  confirmed_total_vnd  bigint NOT NULL,
  open_requests        integer NOT NULL,
  gold_version         bigint NOT NULL,
  published_at         timestamptz NOT NULL
);

-- cdc: đọc nguồn để snapshot + replication
GRANT USAGE ON SCHEMA crm, erp TO cdc;
GRANT SELECT ON ALL TABLES IN SCHEMA crm, erp TO cdc;

-- ingest (pipeline publish): chỉ ghi serving
GRANT USAGE ON SCHEMA serving TO ingest;
GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON ALL TABLES IN SCHEMA serving TO ingest;

-- agent_app (MCP data/actions): đọc CRM/ERP/serving, CHỈ INSERT credit_requests
GRANT USAGE ON SCHEMA crm, erp, serving TO agent_app;
GRANT SELECT ON ALL TABLES IN SCHEMA crm, erp, serving TO agent_app;
GRANT INSERT ON erp.credit_requests TO agent_app;
SQL

echo "init: roles, databases, schema, publication day28_publication OK"
