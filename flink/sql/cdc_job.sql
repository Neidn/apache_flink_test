-- ============================================================
-- Flink SQL : MySQL CDC → PostgreSQL 동기화
-- 실행: flink sql-client -f /opt/flink/sql/cdc_job.sql
-- ============================================================

SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '2';

-- ─────────────────────────────────────────
-- Source: MySQL users 테이블
-- ─────────────────────────────────────────
CREATE TABLE users_source (
  id         BIGINT,
  name       STRING,
  email      STRING,
  status     STRING,
  age        INT,
  created_at TIMESTAMP(3),
  updated_at TIMESTAMP(3),
  PRIMARY KEY (id) NOT ENFORCED
) WITH (
  'connector'     = 'mysql-cdc',
  'hostname'      = 'mysql',
  'port'          = '3306',
  'username'      = 'flinkcdc',
  'password'      = 'cdc1234',
  'database-name' = 'appdb',
  'table-name'    = 'users',
  -- Snapshot 완료 후 Binlog 추적으로 자동 전환
  'scan.startup.mode' = 'initial'
);

-- ─────────────────────────────────────────
-- Source: MySQL orders 테이블
-- ─────────────────────────────────────────
CREATE TABLE orders_source (
  id         BIGINT,
  user_id    BIGINT,
  product    STRING,
  amount     DECIMAL(12,2),
  status     STRING,
  created_at TIMESTAMP(3),
  PRIMARY KEY (id) NOT ENFORCED
) WITH (
  'connector'     = 'mysql-cdc',
  'hostname'      = 'mysql',
  'port'          = '3306',
  'username'      = 'flinkcdc',
  'password'      = 'cdc1234',
  'database-name' = 'appdb',
  'table-name'    = 'orders',
  'scan.startup.mode' = 'initial'
);

-- ─────────────────────────────────────────
-- Sink: PostgreSQL users 테이블
-- ─────────────────────────────────────────
CREATE TABLE users_sink (
  id         BIGINT,
  name       STRING,
  email      STRING,
  status     STRING,
  age        INT,
  created_at TIMESTAMP(3),
  updated_at TIMESTAMP(3),
  PRIMARY KEY (id) NOT ENFORCED
) WITH (
  'connector'   = 'jdbc',
  'url'         = 'jdbc:postgresql://postgres:5432/appdb',
  'table-name'  = 'users',
  'username'    = 'flinkcdc',
  'password'    = 'cdc1234',
  -- Upsert 모드 (PK 기반 INSERT ON CONFLICT UPDATE)
  'sink.buffer-flush.max-rows' = '1000',
  'sink.buffer-flush.interval' = '1s'
);

-- ─────────────────────────────────────────
-- Sink: PostgreSQL orders 테이블
-- ─────────────────────────────────────────
CREATE TABLE orders_sink (
  id         BIGINT,
  user_id    BIGINT,
  product    STRING,
  amount     DECIMAL(12,2),
  status     STRING,
  created_at TIMESTAMP(3),
  PRIMARY KEY (id) NOT ENFORCED
) WITH (
  'connector'   = 'jdbc',
  'url'         = 'jdbc:postgresql://postgres:5432/appdb',
  'table-name'  = 'orders',
  'username'    = 'flinkcdc',
  'password'    = 'cdc1234',
  'sink.buffer-flush.max-rows' = '1000',
  'sink.buffer-flush.interval' = '1s'
);

-- ─────────────────────────────────────────
-- 동기화 시작 (Streaming INSERT)
-- ─────────────────────────────────────────
INSERT INTO users_sink  SELECT * FROM users_source;
INSERT INTO orders_sink SELECT * FROM orders_source;
