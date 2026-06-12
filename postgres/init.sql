CREATE TABLE IF NOT EXISTS users (
  id         BIGINT       NOT NULL,
  name       VARCHAR(100) NOT NULL,
  email      VARCHAR(200) NOT NULL,
  status     VARCHAR(20)  NOT NULL DEFAULT 'active',
  age        INT,
  created_at TIMESTAMP(3),
  updated_at TIMESTAMP(3),
  PRIMARY KEY (id)
);

CREATE TABLE IF NOT EXISTS orders (
  id         BIGINT          NOT NULL,
  user_id    BIGINT          NOT NULL,
  product    VARCHAR(200)    NOT NULL,
  amount     NUMERIC(12,2)   NOT NULL,
  status     VARCHAR(20)     NOT NULL DEFAULT 'pending',
  created_at TIMESTAMP(3),
  PRIMARY KEY (id)
);

GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO flinkcdc;
GRANT USAGE ON SCHEMA public TO flinkcdc;
