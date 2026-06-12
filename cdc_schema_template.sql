-- ============================================================
-- Flink CDC SQL 템플릿 - 스키마별 파일 복사해서 사용
-- 사용법: cp cdc_schema_template.sql cdc_schema_NAME.sql
--         SCHEMA_NAME 을 실제 스키마명으로 일괄 치환
-- ============================================================

-- ─────────────────────────────────────────
-- Source: MySQL (스키마 = DB 단위)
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
  'database-name' = 'SCHEMA_NAME',
  'table-name'    = 'users',
  'scan.startup.mode' = 'initial'
);

-- ─────────────────────────────────────────
-- Sink: PostgreSQL (currentSchema로 타겟 스키마 지정)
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
  'url'         = 'jdbc:postgresql://postgres:5432/appdb?currentSchema=SCHEMA_NAME',
  'table-name'  = 'users',
  'username'    = 'flinkcdc',
  'password'    = 'cdc1234',
  'sink.buffer-flush.max-rows' = '1000',
  'sink.buffer-flush.interval' = '1s'
);

-- ─────────────────────────────────────────
-- 동기화 시작
-- ─────────────────────────────────────────
INSERT INTO users_sink SELECT * FROM users_source;
