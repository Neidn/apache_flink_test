#!/usr/bin/env python3
"""
verify.py
─────────
MySQL(Source)와 PostgreSQL(Sink) 간 데이터 동기화 상태를 검증합니다.

검증 항목:
  1. 행 수 비교
  2. 최신 N건 ID 집합 비교
  3. 랜덤 샘플 행 값 비교

실행:
  python verify.py
  python verify.py --sample 100   # 샘플 수 조정
"""

import argparse
import random

import mysql.connector
import psycopg2

MYSQL_CONFIG = {
    "host": "mysql", "port": 3306,
    "user": "flinkcdc", "password": "cdc1234", "database": "appdb",
}
PG_CONFIG = {
    "host": "postgres", "port": 5432,
    "user": "flinkcdc", "password": "cdc1234", "dbname": "appdb",
}

GREEN = "\033[92m"
RED   = "\033[91m"
RESET = "\033[0m"
BOLD  = "\033[1m"


def ok(msg):  print(f"  {GREEN}✓{RESET} {msg}")
def fail(msg): print(f"  {RED}✗{RESET} {msg}")


def compare_counts(my_cur, pg_cur, table: str):
    my_cur.execute(f"SELECT COUNT(*) FROM {table}")
    pg_cur.execute(f"SELECT COUNT(*) FROM {table}")
    mc = my_cur.fetchone()[0]
    pc = pg_cur.fetchone()[0]
    diff = mc - pc
    if diff == 0:
        ok(f"{table}: 행 수 일치 ({mc:,}행)")
    else:
        fail(f"{table}: MySQL={mc:,}  PostgreSQL={pc:,}  차이={diff:+,}")
    return mc, pc


def compare_ids(my_cur, pg_cur, table: str, n: int = 1000):
    my_cur.execute(f"SELECT id FROM {table} ORDER BY id DESC LIMIT {n}")
    pg_cur.execute(f"SELECT id FROM {table} ORDER BY id DESC LIMIT {n}")
    my_ids = {r[0] for r in my_cur.fetchall()}
    pg_ids = {r[0] for r in pg_cur.fetchall()}
    missing = my_ids - pg_ids
    extra   = pg_ids - my_ids
    if not missing and not extra:
        ok(f"{table}: 최신 {n}건 ID 집합 일치")
    else:
        if missing: fail(f"{table}: PG에 없는 ID {len(missing)}건 (예: {list(missing)[:5]})")
        if extra:   fail(f"{table}: PG에만 있는 ID {len(extra)}건 (예: {list(extra)[:5]})")


def compare_rows(my_cur, pg_cur, table: str, columns: list, sample: int = 20):
    # 공통 ID 샘플 추출
    my_cur.execute(f"SELECT id FROM {table} ORDER BY RAND() LIMIT {sample}")
    ids = [r[0] for r in my_cur.fetchall()]
    if not ids:
        return

    placeholders_my = ",".join(["%s"] * len(ids))
    placeholders_pg = ",".join(["%s"] * len(ids))
    cols = ", ".join(columns)

    my_cur.execute(f"SELECT {cols} FROM {table} WHERE id IN ({placeholders_my})", ids)
    pg_cur.execute(f"SELECT {cols} FROM {table} WHERE id IN ({placeholders_pg})", ids)

    my_rows = {r[0]: r for r in my_cur.fetchall()}
    pg_rows = {r[0]: r for r in pg_cur.fetchall()}

    mismatches = 0
    for rid in my_rows:
        if rid not in pg_rows:
            mismatches += 1
        elif my_rows[rid] != pg_rows[rid]:
            mismatches += 1

    if mismatches == 0:
        ok(f"{table}: 랜덤 {len(ids)}건 값 일치")
    else:
        fail(f"{table}: {mismatches}건 불일치")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--sample", type=int, default=20, help="값 비교 샘플 수")
    args = parser.parse_args()

    print(f"\n{BOLD}═══════════════════════════════════════{RESET}")
    print(f"{BOLD}  CDC 동기화 검증 (MySQL ↔ PostgreSQL){RESET}")
    print(f"{BOLD}═══════════════════════════════════════{RESET}\n")

    my_conn = mysql.connector.connect(**MYSQL_CONFIG)
    pg_conn = psycopg2.connect(**PG_CONFIG)
    my_cur = my_conn.cursor()
    pg_cur = pg_conn.cursor()

    for table, cols in [
        ("users",  ["id", "name", "email", "status"]),
        ("orders", ["id", "user_id", "product", "status"]),
    ]:
        print(f"{BOLD}[ {table} ]{RESET}")
        compare_counts(my_cur, pg_cur, table)
        compare_ids(my_cur, pg_cur, table)
        compare_rows(my_cur, pg_cur, table, cols, args.sample)
        print()

    my_cur.close(); pg_cur.close()
    my_conn.close(); pg_conn.close()
    print("검증 완료\n")


if __name__ == "__main__":
    main()
