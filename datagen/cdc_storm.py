#!/usr/bin/env python3
"""
cdc_storm.py
────────────
Flink CDC가 동작 중인 동안 MySQL에 지속적으로 DML 이벤트를 발생시킵니다.
INSERT / UPDATE / DELETE 를 무작위로 섞어서 CDC 파이프라인의 실시간 처리를
테스트합니다.

실행:
  python cdc_storm.py --tps 500        # 초당 500 이벤트
  python cdc_storm.py --tps 1000 --duration 120   # 2분간 1000 TPS
  python cdc_storm.py --workers 4 --tps 2000      # 4스레드로 2000 TPS

출력 예시:
  [00:30] INSERT 8,412 | UPDATE 4,201 | DELETE 2,100 | Total 14,713 | TPS 490
"""

import argparse
import random
import signal
import sys
import threading
import time
from datetime import datetime

import mysql.connector
from faker import Faker

DB_CONFIG = {
    "host": "mysql",
    "port": 3306,
    "user": "flinkcdc",
    "password": "cdc1234",
    "database": "appdb",
    "autocommit": True,
}

FAKE = Faker("ko_KR")
STATUSES_USER  = ["active", "inactive", "banned"]
STATUSES_ORDER = ["pending", "paid", "shipped", "cancelled"]
PRODUCTS = ["노트북", "마우스", "키보드", "모니터", "헤드셋", "SSD", "RAM"]

# 공유 카운터 (thread-safe)
counters = {"insert": 0, "update": 0, "delete": 0}
lock = threading.Lock()
stop_event = threading.Event()


def get_random_user_id(cur):
    cur.execute("SELECT id FROM users ORDER BY RAND() LIMIT 1")
    row = cur.fetchone()
    return row[0] if row else None


def worker(tps_per_worker: int):
    """단일 스레드에서 DML 이벤트 생성"""
    conn = mysql.connector.connect(**DB_CONFIG)
    cur = conn.cursor()
    interval = 1.0 / tps_per_worker if tps_per_worker > 0 else 0

    while not stop_event.is_set():
        loop_start = time.time()

        op = random.choices(["insert", "update", "delete"], weights=[60, 30, 10])[0]

        try:
            if op == "insert":
                cur.execute(
                    "INSERT INTO users (name, email, status, age) VALUES (%s,%s,%s,%s)",
                    (FAKE.name(), FAKE.unique.email(), random.choice(STATUSES_USER), random.randint(18, 70)),
                )
            elif op == "update":
                uid = get_random_user_id(cur)
                if uid:
                    cur.execute(
                        "UPDATE users SET status=%s, age=%s WHERE id=%s",
                        (random.choice(STATUSES_USER), random.randint(18, 70), uid),
                    )
            else:  # delete
                uid = get_random_user_id(cur)
                if uid:
                    cur.execute("DELETE FROM users WHERE id=%s", (uid,))

            with lock:
                counters[op] += 1

        except mysql.connector.errors.IntegrityError:
            pass  # Unique 충돌 등 무시

        elapsed = time.time() - loop_start
        sleep = interval - elapsed
        if sleep > 0:
            time.sleep(sleep)

    cur.close()
    conn.close()


def monitor(duration: int):
    """통계 출력 스레드"""
    start = time.time()
    prev_total = 0

    while not stop_event.is_set():
        time.sleep(5)
        elapsed = int(time.time() - start)
        with lock:
            ins  = counters["insert"]
            upd  = counters["update"]
            dlt  = counters["delete"]
        total = ins + upd + dlt
        tps = (total - prev_total) / 5
        prev_total = total

        mm, ss = divmod(elapsed, 60)
        print(
            f"[{mm:02d}:{ss:02d}]  "
            f"INSERT {ins:>8,}  UPDATE {upd:>8,}  DELETE {dlt:>6,}  "
            f"| Total {total:>10,}  | TPS {tps:>6.0f}"
        )

        if duration and elapsed >= duration:
            print("\n⏱ 지정 시간 완료, 종료합니다.")
            stop_event.set()


def signal_handler(sig, frame):
    print("\n\n🛑 Ctrl+C 감지, 종료 중...")
    stop_event.set()


def main():
    parser = argparse.ArgumentParser(description="CDC 실시간 DML 부하 생성기")
    parser.add_argument("--tps",      type=int, default=200,  help="목표 TPS (기본: 200)")
    parser.add_argument("--workers",  type=int, default=2,    help="스레드 수 (기본: 2)")
    parser.add_argument("--duration", type=int, default=0,    help="실행 시간(초), 0=무한 (기본: 0)")
    args = parser.parse_args()

    signal.signal(signal.SIGINT, signal_handler)

    tps_per_worker = max(1, args.tps // args.workers)
    print(f"\n▶ CDC Storm 시작")
    print(f"  목표 TPS: {args.tps}  |  워커: {args.workers}  |  워커당 TPS: {tps_per_worker}")
    print(f"  DML 비율: INSERT 60% / UPDATE 30% / DELETE 10%")
    print(f"  {'무한 실행' if not args.duration else f'{args.duration}초 실행'}\n")
    print(f"  {'elapsed':>8}  {'INSERT':>8}  {'UPDATE':>8}  {'DELETE':>8}  {'Total':>12}  {'TPS':>8}")
    print("  " + "─" * 72)

    # 워커 스레드 시작
    threads = [
        threading.Thread(target=worker, args=(tps_per_worker,), daemon=True)
        for _ in range(args.workers)
    ]
    for t in threads:
        t.start()

    # 모니터 스레드
    mon = threading.Thread(target=monitor, args=(args.duration,), daemon=True)
    mon.start()

    # 종료 대기
    stop_event.wait()
    for t in threads:
        t.join(timeout=3)

    with lock:
        total = counters["insert"] + counters["update"] + counters["delete"]
    print(f"\n✓ 최종: INSERT {counters['insert']:,} / UPDATE {counters['update']:,} / DELETE {counters['delete']:,}")
    print(f"  총 이벤트: {total:,}건\n")


if __name__ == "__main__":
    main()
