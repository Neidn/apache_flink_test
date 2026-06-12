-- ============================================================
-- MySQL 초기화 스크립트
-- ============================================================

USE appdb;

-- 테스트용 메인 테이블
CREATE TABLE IF NOT EXISTS users (
  id         BIGINT       NOT NULL AUTO_INCREMENT,
  name       VARCHAR(100) NOT NULL,
  email      VARCHAR(200) NOT NULL,
  status     ENUM('active','inactive','banned') NOT NULL DEFAULT 'active',
  age        INT,
  created_at DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  updated_at DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
  PRIMARY KEY (id),
  INDEX idx_status (status),
  INDEX idx_created_at (created_at)
);

-- 주문 테이블 (관계형 데이터 테스트)
CREATE TABLE IF NOT EXISTS orders (
  id         BIGINT         NOT NULL AUTO_INCREMENT,
  user_id    BIGINT         NOT NULL,
  product    VARCHAR(200)   NOT NULL,
  amount     DECIMAL(12,2)  NOT NULL,
  status     ENUM('pending','paid','shipped','cancelled') NOT NULL DEFAULT 'pending',
  created_at DATETIME(3)    NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  PRIMARY KEY (id),
  INDEX idx_user_id (user_id),
  INDEX idx_status (status)
);

-- CDC 계정 권한 (MYSQL_USER로 생성된 flinkcdc 계정에 Replication 권한 추가)
GRANT SELECT, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'flinkcdc'@'%';
FLUSH PRIVILEGES;
