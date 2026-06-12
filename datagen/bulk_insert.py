#!/usr/bin/env python3
"""
bulk_insert.py
──────────────
MySQL에 대용량 테스트 데이터를 빠르게 삽입합니다.

실행:
  python bulk_insert.py --rows 1000000   # 100만 행
  python bulk_insert.py --rows 5000000   # 500만 행 (~수백 MB)

전략:
  - executemany() 배치 삽입 (5000행/배치)
  - 멀티스레드로 users / orders 동시 삽입
  - tqdm 진행 바로 실시간 속도 확인
"""

import argparse
import random
import threading
import time
from datetime import datetime, timedelta

import mysql.connector
from faker import Faker
from tqdm import tqdm

# ── 설정 ──────────────────────────────────────────────────────
DB_CONFIG = {
    "host": "mysql",
    "port": 3306,
    "user": "flinkcdc",
    "password": "cdc1234",
    "database": "appdb",
    "autocommit": False,
}

BATCH_SIZE = 5_000       # 배치당 행 수
FAKE = Faker("ko_KR")    # 한국어 더미 데이터

STATUSES_USER  = ["active", "inactive", "banned"]
STATUSES_ORDER = ["pending", "paid", "shipped", "cancelled"]
PRODUCTS = [
    "노트북", "마우스", "키보드", "모니터", "헤드셋",
    "웹캠", "USB 허브", "SSD", "RAM", "그래픽카드",
]


def random_dt(days_back: int = 365) -> str:
    """최근 N일 내 랜덤 datetime 문자열 반환"""
    delta = timedelta(
        days=random.randint(0, days_back),
        seconds=random.randint(0, 86400),
    )
    return (datetime.now() - delta).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


def unique_email(seq: int) -> str:
    """시퀀스 번호 기반 고유 이메일 - 중복 없음, 속도 빠름"""
    domains = ["gmail.com", "naver.com", "kakao.com", "daum.net", "outlook.com"]
    return f"user_{seq}_{random.randint(100,999)}@{random.choice(domains)}"


def insert_users(total: int):
    """users 테이블에 total 행 삽입"""
    conn = mysql.connector.connect(**DB_CONFIG)
    cur = conn.cursor()

    # 현재 max id 확인 (재실행 시 시퀀스 충돌 방지)
    cur.execute("SELECT COALESCE(MAX(id), 0) FROM users")
    seq_offset = cur.fetchone()[0]

    inserted = 0
    with tqdm(total=total, desc="users  ", unit="rows", colour="cyan") as pbar:
        while inserted < total:
            batch = min(BATCH_SIZE, total - inserted)
            rows = [
                (
                    FAKE.name(),
                    unique_email(seq_offset + inserted + i),
                    random.choice(STATUSES_USER),
                    random.randint(18, 70),
                    random_dt(),
                )
                for i in range(batch)
            ]
            cur.executemany(
                "INSERT INTO users (name, email, status, age, created_at) VALUES (%s,%s,%s,%s,%s)",
                rows,
            )
            conn.commit()
            inserted += batch
            pbar.update(batch)

    cur.close()
    conn.close()
    print(f"✓ users {total:,}행 삽입 완료")


def insert_orders(total_users: int, order_ratio: float = 3.0):
    """
    orders 테이블에 삽입
    order_ratio: 사용자 1명당 평균 주문 수
    """
    total_orders = int(total_users * order_ratio)
    conn = mysql.connector.connect(**DB_CONFIG)
    cur = conn.cursor()

    # 실제 존재하는 user_id 범위 확인
    cur.execute("SELECT MIN(id), MAX(id) FROM users")
    min_id, max_id = cur.fetchone()
    if not min_id:
        print("⚠ users 테이블이 비어있습니다. users 먼저 삽입하세요.")
        return

    inserted = 0
    with tqdm(total=total_orders, desc="orders ", unit="rows", colour="green") as pbar:
        while inserted < total_orders:
            batch = min(BATCH_SIZE, total_orders - inserted)
            rows = [
                (
                    random.randint(min_id, max_id),
                    random.choice(PRODUCTS),
                    round(random.uniform(5_000, 3_000_000), 2),
                    random.choice(STATUSES_ORDER),
                    random_dt(),
                )
                for _ in range(batch)
            ]
            cur.executemany(
                "INSERT INTO orders (user_id, product, amount, status, created_at) VALUES (%s,%s,%s,%s,%s)",
                rows,
            )
            conn.commit()
            inserted += batch
            pbar.update(batch)

    cur.close()
    conn.close()
    print(f"✓ orders {total_orders:,}행 삽입 완료")


def main():
    parser = argparse.ArgumentParser(description="대용량 MySQL 테스트 데이터 생성기")
    parser.add_argument("--rows",  type=int,   default=100_000, help="삽입할 users 행 수 (기본: 100,000)")
    parser.add_argument("--ratio", type=float, default=3.0,     help="사용자당 평균 주문 수 (기본: 3.0)")
    parser.add_argument("--no-orders", action="store_true",     help="orders 테이블 생략")
    args = parser.parse_args()

    start = time.time()
    print(f"\n▶ 데이터 생성 시작: users {args.rows:,}행 / orders {int(args.rows * args.ratio):,}행")
    print(f"  배치 크기: {BATCH_SIZE:,}행\n")

    # users 먼저 삽입 (orders가 FK 참조)
    insert_users(args.rows)

    if not args.no_orders:
        insert_orders(args.rows, args.ratio)

    elapsed = time.time() - start
    total = args.rows + (0 if args.no_orders else int(args.rows * args.ratio))
    print(f"\n✓ 완료: {total:,}행 / {elapsed:.1f}초 / {total/elapsed:,.0f} rows/sec")


if __name__ == "__main__":
    main()
