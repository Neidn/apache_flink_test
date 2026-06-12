# Apache Flink CDC 실습 환경
## MySQL → PostgreSQL 실시간 동기화

---

## 이 문서의 목표

```
1단계: 로컬 Docker 환경에서 Flink CDC 동작 원리 이해
2단계: DML(컬럼 추가/삭제/변경/변환) 처리 방법 실습
3단계: 실 운영 환경에 적용할 수 있는 패턴 습득
```

---

## 디렉터리 구조

```
.
├── docker-compose.yml
├── mysql/
│   ├── my.cnf                # MySQL Binlog 설정
│   └── init.sql              # 스키마 + CDC 권한
├── postgres/
│   └── init.sql              # Sink 스키마
├── flink/
│   ├── checkpoints/          # 체크포인트 저장 (로컬 바인드 마운트)
│   ├── lib/                  # CDC JAR 파일
│   └── sql/
│       └── cdc_job.sql       # Flink SQL 파이프라인 정의
└── datagen/
    ├── bulk_insert.py        # 대용량 초기 데이터 생성
    ├── cdc_storm.py          # 실시간 DML 부하 생성
    └── verify.py             # 동기화 검증
```

---

## 0. 사전 준비

> Docker Compose 실행 전에 반드시 파일을 먼저 생성해야 합니다.
> 파일이 없는 상태에서 compose를 먼저 실행하면 Docker가 해당 경로를
> 빈 디렉터리로 자동 생성해서 `Is a directory` 에러가 발생합니다.

### 디렉터리 생성

```bash
mkdir -p mysql postgres flink/lib flink/checkpoints flink/sql datagen
chmod 777 flink/checkpoints
```

### MySQL 설정 파일 (my.cnf)

```bash
cat > mysql/my.cnf << 'EOF'
[mysqld]
server-id                  = 1
log_bin                    = mysql-bin
binlog_format              = ROW
binlog_row_image           = FULL
binlog_expire_logs_seconds = 604800
EOF
```

| 옵션 | 값 | 설명 |
|---|---|---|
| `server-id` | 1 | 복제 구성 고유 ID |
| `log_bin` | mysql-bin | Binlog 활성화 |
| `binlog_format` | ROW | 행 단위 변경 기록 (CDC 필수) |
| `binlog_row_image` | FULL | 변경 전/후 전체 컬럼 기록 |
| `binlog_expire_logs_seconds` | 604800 | Binlog 보존 7일 (MySQL 8.0 방식) |

### MySQL init.sql

```bash
cat > mysql/init.sql << 'EOF'
USE appdb;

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

GRANT SELECT, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'flinkcdc'@'%';
FLUSH PRIVILEGES;
EOF
```

### PostgreSQL init.sql

```bash
cat > postgres/init.sql << 'EOF'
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
EOF
```

파일 생성 확인:

```bash
file mysql/my.cnf mysql/init.sql postgres/init.sql
# 모두 ASCII text 이어야 함
```

### JAR 파일 다운로드

```bash
# MySQL CDC Connector
# 주의: 3.1.x부터 groupId com.ververica → org.apache.flink 로 변경됨
# 주의: 3.1.1은 Maven Central에 실행 JAR 없음 → 3.1.0 사용
wget -P flink/lib \
  https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-mysql-cdc/3.1.0/flink-sql-connector-mysql-cdc-3.1.0.jar

# JDBC Connector (Flink 1.19용)
wget -P flink/lib \
  https://repo1.maven.org/maven2/org/apache/flink/flink-connector-jdbc/3.2.0-1.19/flink-connector-jdbc-3.2.0-1.19.jar

# MySQL JDBC 드라이버 (CDC Connector와 별도로 필요)
wget -P flink/lib \
  https://repo1.maven.org/maven2/com/mysql/mysql-connector-j/8.0.33/mysql-connector-j-8.0.33.jar

# PostgreSQL JDBC 드라이버
wget -P flink/lib \
  https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.3/postgresql-42.7.3.jar
```

```bash
ls -lh flink/lib/
# flink-sql-connector-mysql-cdc-3.1.0.jar
# flink-connector-jdbc-3.2.0-1.19.jar
# mysql-connector-j-8.0.33.jar
# postgresql-42.7.3.jar
```

---

## 1. 환경 시작

```bash
docker compose up -d
docker compose ps
```

| 컨테이너 | 역할 | 접속 |
|---|---|---|
| cdc-mysql | Source DB | localhost:3306 |
| cdc-postgres | Sink DB | localhost:5432 |
| cdc-jobmanager | Flink 잡 관리 | http://localhost:8081 |
| cdc-taskmanager | Flink 처리 워커 | — |
| cdc-datagen | 데이터 생성 | — |
| cdc-adminer | DB 웹 UI | http://localhost:8080 |

Adminer 접속 정보:

| | MySQL | PostgreSQL |
|---|---|---|
| System | MySQL | PostgreSQL |
| Server | mysql | postgres |
| User | flinkcdc | flinkcdc |
| Password | cdc1234 | cdc1234 |
| Database | appdb | appdb |

---

## 2. 초기 데이터 생성

```bash
docker exec -it cdc-datagen bash

# 10만 행 (빠른 확인용)
python bulk_insert.py --rows 100000

# 100만 행
python bulk_insert.py --rows 1000000

# 500만 행 + 주문 1500만 행
python bulk_insert.py --rows 5000000 --ratio 3
```

| 규모 | --rows | 소요 시간 | 디스크 |
|---|---|---|---|
| 소규모 | 100,000 | ~30초 | ~50 MB |
| 중규모 | 1,000,000 | ~5분 | ~500 MB |
| 대규모 | 5,000,000 | ~25분 | ~2.5 GB |

---

## 3. Flink CDC 파이프라인 시작

```bash
docker exec -it cdc-jobmanager \
  ./bin/sql-client.sh -f /opt/flink/sql/cdc_job.sql
```

Flink Web UI(http://localhost:8081) → Jobs → RUNNING 상태 확인

파이프라인 동작 순서:

```
1단계: Snapshot  — SELECT * FROM users 전체를 PostgreSQL에 적재
2단계: Streaming — Snapshot 완료 시점부터 Binlog 실시간 추적
                   INSERT / UPDATE / DELETE 자동 반영
```

---

## 4. 실시간 DML 부하 테스트

Flink가 RUNNING 상태일 때 DML 이벤트를 발생시켜 CDC 처리를 확인합니다.

```bash
docker exec -it cdc-datagen bash

python cdc_storm.py                                  # 200 TPS (기본)
python cdc_storm.py --tps 1000 --workers 4           # 1000 TPS
python cdc_storm.py --tps 500 --duration 60          # 60초 실행
```

---

## 5. 동기화 검증

```bash
docker exec -it cdc-datagen bash
pip install psycopg2-binary --quiet   # 최초 1회

python verify.py
python verify.py --sample 100
```

출력 예시:

```
[ users ]
  ✓ users: 행 수 일치 (1,000,000행)
  ✓ users: 최신 1000건 ID 집합 일치
  ✓ users: 랜덤 20건 값 일치
```

---

## 6. Flink CDC DML 처리 패턴 (핵심)

Flink CDC의 핵심 구조는 Source/Sink 테이블을 독립적으로 정의하고
그 사이의 **SELECT가 변환 레이어** 역할을 한다는 것입니다.
Source와 Sink의 컬럼명/타입이 달라도 SELECT에서 맞춰주면 됩니다.

```
MySQL(Source)           Flink SQL SELECT              PostgreSQL(Sink)
─────────────           ────────────────              ────────────────
old_col        ──────►  old_col AS new_col   ──────►  new_col
int_col        ──────►  CAST(int_col AS BIGINT)        bigint_col
first + last   ──────►  CONCAT(first,' ',last)         full_name
```

### 패턴 1 — 컬럼 추가 (무중단 가능)

순서 중요: **PostgreSQL 먼저 → MySQL 나중**
Flink가 MySQL에서 새 컬럼을 읽을 때 PostgreSQL에 이미 컬럼이 있어야 합니다.

```bash
# Step 1: PostgreSQL(Sink)에 먼저 추가
docker exec -it cdc-postgres psql -U flinkcdc -d appdb -c \
  "ALTER TABLE users ADD COLUMN phone VARCHAR(20);"

# Step 2: MySQL(Source)에 추가
docker exec -it cdc-mysql mysql -u flinkcdc -pcdc1234 appdb -e \
  "ALTER TABLE users ADD COLUMN phone VARCHAR(20);"

# Step 3: cdc_job.sql의 users_source, users_sink 양쪽에 컬럼 추가
# Step 4: Job Savepoint 저장 후 재시작
docker exec -it cdc-jobmanager ./bin/flink list
docker exec -it cdc-jobmanager \
  ./bin/flink savepoint <JOB_ID> /flink/checkpoints/manual
docker exec -it cdc-jobmanager \
  ./bin/sql-client.sh -f /opt/flink/sql/cdc_job.sql
```

### 패턴 2 — 컬럼 삭제 (중단 필요)

순서 중요: **Job 중단 → MySQL 먼저 → PostgreSQL 나중**

```bash
# Step 1: Job 중단 (Savepoint 저장)
docker exec -it cdc-jobmanager \
  ./bin/flink cancel --withSavepoint /flink/checkpoints/manual <JOB_ID>

# Step 2: MySQL에서 먼저 삭제
docker exec -it cdc-mysql mysql -u flinkcdc -pcdc1234 appdb -e \
  "ALTER TABLE users DROP COLUMN phone;"

# Step 3: PostgreSQL에서 삭제
docker exec -it cdc-postgres psql -U flinkcdc -d appdb -c \
  "ALTER TABLE users DROP COLUMN phone;"

# Step 4: cdc_job.sql 수정 후 Job 재시작
docker exec -it cdc-jobmanager \
  ./bin/sql-client.sh -f /opt/flink/sql/cdc_job.sql
```

### 패턴 3 — 컬럼명 변경 (AS 매핑)

MySQL과 PostgreSQL의 컬럼명이 달라도 SELECT의 AS로 연결합니다.

```sql
-- cdc_job.sql 수정
INSERT INTO users_sink
SELECT
  id,
  username AS name,     -- MySQL: username → PostgreSQL: name
  email,
  status,
  age,
  created_at,
  updated_at
FROM users_source;
```

운영 적용 포인트: 신규 컬럼을 병행 운영하면서 안전하게 전환할 수 있습니다.

```sql
-- 1. MySQL에 신규 컬럼 추가 (구 컬럼 유지)
ALTER TABLE users ADD COLUMN username VARCHAR(100);
UPDATE users SET username = name;

-- 2. Flink SQL에서 AS 매핑으로 전환
-- 3. 안정화 확인 후 구 컬럼 제거
ALTER TABLE users DROP COLUMN name;
```

### 패턴 4 — 타입 변환 (CAST)

```sql
INSERT INTO users_sink
SELECT
  id,
  name,
  CAST(age AS BIGINT)           AS age,
  CAST(created_at AS TIMESTAMP) AS created_at
FROM users_source;
```

### 패턴 5 — 데이터 가공/필터링

SELECT에 어떤 SQL 표현식이든 사용할 수 있습니다.
단순 복제가 아니라 이관 중 데이터 정제까지 동시에 처리할 수 있는 게
Flink CDC의 핵심 강점입니다.

```sql
INSERT INTO users_sink
SELECT
  id,
  CONCAT(first_name, ' ', last_name) AS name,   -- 컬럼 합치기
  LOWER(email)                       AS email,   -- 소문자 정규화
  age
FROM users_source
WHERE status = 'active';                         -- 특정 행만 동기화
```

### 실 운영 환경 적용 시 체크리스트

```
□ MySQL Binlog 설정 확인 (binlog_format=ROW, binlog_row_image=FULL)
□ CDC 전용 계정 권한 확인 (REPLICATION SLAVE, REPLICATION CLIENT)
□ Source/Sink 테이블 스키마 사전 일치 확인
□ Checkpoint 저장소 설정 (S3/MinIO/NFS)
□ TaskManager 메모리/CPU 리소스 산정
□ Full Load 완료 후 Binlog Lag 모니터링
□ Cut-over 전 Lag = 0 확인
□ 롤백 시나리오 준비 (Savepoint 보관)
```

---

## 7. Checkpoint / Savepoint

```bash
# Job 목록 확인
docker exec -it cdc-jobmanager ./bin/flink list

# Savepoint 생성 (업그레이드/재시작 전 반드시 실행)
docker exec -it cdc-jobmanager \
  ./bin/flink savepoint <JOB_ID> /flink/checkpoints/manual

# Savepoint에서 재시작
docker exec -it cdc-jobmanager \
  ./bin/flink run -s /flink/checkpoints/manual/<SAVEPOINT_ID> \
  /opt/flink/usrlib/job.jar
```

---

## 8. 환경 종료

```bash
docker compose down        # 컨테이너만 종료 (데이터 보존)
docker compose down -v     # 컨테이너 + 볼륨 모두 삭제 (초기화)
```

---

## 트러블슈팅

**`Is a directory` (MySQL/PostgreSQL 시작 실패)**

```bash
rm -rf mysql/init.sql mysql/my.cnf postgres/init.sql
# '0. 사전 준비' 절차대로 파일 재생성
docker compose down -v && docker compose up -d
```

**`ClassNotFoundException: com.mysql.cj.jdbc.Driver`**

```bash
# MySQL JDBC 드라이버 누락 — CDC Connector와 별도로 필요
wget -P flink/lib \
  https://repo1.maven.org/maven2/com/mysql/mysql-connector-j/8.0.33/mysql-connector-j-8.0.33.jar
docker cp flink/lib/mysql-connector-j-8.0.33.jar cdc-jobmanager:/opt/flink/lib/
docker cp flink/lib/mysql-connector-j-8.0.33.jar cdc-taskmanager:/opt/flink/lib/
docker compose restart jobmanager taskmanager
```

**`Failed to create directory for shared state` (체크포인트 권한)**

```bash
mkdir -p flink/checkpoints && chmod 777 flink/checkpoints
# docker-compose.yml volumes: named volume → ./flink/checkpoints 로 변경
docker compose up -d jobmanager taskmanager
```

**Adminer `Failed to listen on [::]:8080` (IPv6 없는 환경)**

```bash
# docker-compose.yml adminer 서비스에 추가
# command: php -S 0.0.0.0:8080 -t /var/www/html
docker compose up -d adminer
```

**MySQL Binlog 설정 확인**

```bash
docker exec cdc-mysql mysql -uroot -proot1234 \
  -e "SHOW VARIABLES LIKE 'log_bin';
      SHOW VARIABLES LIKE 'binlog_format';
      SHOW VARIABLES LIKE 'binlog_row_image';
      SHOW VARIABLES LIKE 'binlog_expire_logs_seconds';"
```

**Flink Job FAILED**

```bash
docker logs cdc-taskmanager | grep -i error
docker exec -it cdc-jobmanager ./bin/flink list
```

**PostgreSQL 권한 오류**

```bash
docker exec cdc-postgres psql -U flinkcdc -d appdb -c "\dp users"
```

---

## 멀티 스키마 운영

스키마가 여러 개일 때 각 스키마를 독립된 Flink Job으로 운영합니다.
스키마별로 장애 격리, 독립 재시작, Lag 모니터링이 가능합니다.

### 파일 구조

```
flink/sql/
├── cdc_schema_template.sql   # 템플릿 (복사 후 사용)
├── cdc_schema_a.sql          # schema_a 전용 Job
├── cdc_schema_b.sql          # schema_b 전용 Job
├── run_all_schemas.sh        # 전체 Job 일괄 제출
└── savepoint_all.sh          # 전체 Job Savepoint 일괄 생성
```

### 스키마 추가 절차

템플릿을 복사해서 스키마명만 치환합니다.

```bash
# 1. 템플릿 복사
cp flink/sql/cdc_schema_template.sql flink/sql/cdc_schema_a.sql

# 2. 스키마명 일괄 치환 (SCHEMA_NAME → schema_a)
sed -i 's/SCHEMA_NAME/schema_a/g' flink/sql/cdc_schema_a.sql

# 3. 치환 결과 확인
grep -n 'schema_a' flink/sql/cdc_schema_a.sql

# 4. 컨테이너에 복사
docker cp flink/sql/cdc_schema_a.sql \
  cdc-jobmanager:/opt/flink/sql/cdc_schema_a.sql
```

### PostgreSQL 스키마 생성 및 권한

```sql
-- 스키마 생성
CREATE SCHEMA schema_a;

-- 권한 부여
GRANT USAGE ON SCHEMA schema_a TO flinkcdc;
GRANT SELECT, INSERT, UPDATE, DELETE
  ON ALL TABLES IN SCHEMA schema_a TO flinkcdc;

-- 이후 생성 테이블에도 자동 적용
ALTER DEFAULT PRIVILEGES IN SCHEMA schema_a
  GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO flinkcdc;
```

### Job 실행

**개별 실행**

```bash
docker exec -it cdc-jobmanager \
  ./bin/sql-client.sh -f /opt/flink/sql/cdc_schema_a.sql

docker exec -it cdc-jobmanager \
  ./bin/sql-client.sh -f /opt/flink/sql/cdc_schema_b.sql
```

**일괄 실행 (run_all_schemas.sh)**

```bash
# 전체 실행
bash flink/sql/run_all_schemas.sh

# 특정 스키마만 실행
bash flink/sql/run_all_schemas.sh schema_a schema_b
```

스크립트 동작:
- `cdc_*.sql` 파일을 자동 수집해서 순차 제출
- 이미 RUNNING 중인 Job은 건너뜀 (중복 방지)
- 제출 간격 3초 (JobManager 과부하 방지)
- 성공/실패 요약 및 로그 파일 저장

### Savepoint 일괄 생성

스키마 추가/변경/재시작 전에 실행합니다.

```bash
# 전체 Job Savepoint
bash flink/sql/savepoint_all.sh

# 특정 Job만
bash flink/sql/savepoint_all.sh <JOB_ID>
```

저장 위치: `/flink/checkpoints/savepoints/`

### Job 상태 모니터링

```bash
# 전체 Job 목록 및 상태
docker exec -it cdc-jobmanager ./bin/flink list

# 특정 스키마 Job만 확인
docker exec -it cdc-jobmanager ./bin/flink list \
  | grep -E 'schema_a|schema_b'
```

Flink Web UI(http://localhost:8081)에서 스키마별 Job이 분리되어 표시되며
각 Job의 Lag, Checkpoint 상태를 독립적으로 확인할 수 있습니다.

### 스키마별 방식 선택 기준

| 상황 | 권장 방식 |
|---|---|
| 스키마별 Cut-over 시점이 다름 | 파일 분리 (독립 Job) |
| 스키마별 담당자/팀이 다름 | 파일 분리 (독립 Job) |
| 스키마 간 테이블이 JOIN 관계 | 단일 파일 (통합 Job) |
| TaskManager 슬롯이 제한적 | 단일 파일 (통합 Job) |
| 장애 격리가 중요 | 파일 분리 (독립 Job) |
