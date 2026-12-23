"""M6 timings: queries (M3), transactions (M4), shard scaling and failover (M5).
Writes results/m6_*.csv.   python benchmarks/bench_m6.py"""
import contextlib
import csv
import io
import os
import platform
import random
import shutil
import statistics
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, ROOT)
from dist.local import LocalCluster     # noqa: E402
from dist.router import Router          # noqa: E402
from system import System               # noqa: E402

REPEATS = 3


def median_ms(fn, n=REPEATS):
    times = []
    for _ in range(n):
        start = time.perf_counter()
        fn()
        times.append(time.perf_counter() - start)
    return round(statistics.median(times) * 1000, 3)


def save(name, header, rows):
    with open(os.path.join(ROOT, "results", name), "w", newline="") as f:
        csv.writer(f).writerows([header] + rows)
    print(f"\n{name}")
    for row in [header] + rows:
        print(" | ".join(map(str, row)))


def queries_and_transactions():
    joins, txns = [], []
    for n in (100, 1000, 5000):
        path = tempfile.mkdtemp()
        s = System(path)
        for name in ("orders", "products"):
            s.db.create_table(name, [("id", "INT"), ("ref", "INT")])
        s.db.table("products").insert_many([(i, 0) for i in range(n)])
        s.db.table("orders").insert_many([(i, i % n) for i in range(n)])
        q = s.queries
        load = median_ms(lambda: q.storage.get_table("orders"))
        left, right = q.storage.get_table("orders"), q.storage.get_table("products")
        nl = median_ms(lambda: q.nested_loop_join(left, right, "ref", "id"), 1 if n > 1000 else REPEATS)
        hashed = median_ms(lambda: q.hash_join(left, right, "ref", "id"))
        joins.append([n, load, nl, hashed])
        s.close()
        shutil.rmtree(path)
    for level in ("READ_COMMITTED", "REPEATABLE_READ", "SERIALIZABLE"):
        path = tempfile.mkdtemp()
        s = System(path)
        s.db.create_table("t", [("id", "INT"), ("v", "INT")])
        s.db.table("t").insert_many([(i, 0) for i in range(100)])
        ids = iter(range(100))

        def one():
            i = next(ids)
            s.tm.begin(i, level)
            s.tm.write(i, "t", i, {"id": i, "v": 1})
            s.tm.commit(i)

        with contextlib.redirect_stdout(io.StringIO()):     # M4 prints on every call
            ms = median_ms(one, 100)
        txns.append([level, 100, ms])
        s.close()
        shutil.rmtree(path)
    save("m6_joins.csv", ["rows_per_table", "table_load_ms", "nested_loop_ms", "hash_join_ms"], joins)
    save("m6_local_txn.csv", ["isolation", "transactions", "median_ms"], txns)


def scaling_and_failover():
    scaling, failover = [], []
    for shards in (1, 2, 3):
        with LocalCluster(shards=shards) as cluster:
            router = Router(cluster.client, shards)
            for i in range(200):
                router.add_customer(i, "c", "north")
                router.add_product(i, "p", "books", 10, 10**6)

            def order(i):       # customer and product share a key, so one shard per order
                return router.create_order(i, i % 200, "2026-12-23", [(i % 200, 1)])["committed"]

            start = time.perf_counter()
            with ThreadPoolExecutor(16) as pool:
                done = sum(pool.map(order, range(600)))
            seconds = time.perf_counter() - start
            scaling.append([shards, (shards + 1) * 3, done, round(done / seconds, 1)])

            if shards == 3:
                for trial in range(1, 6):
                    leader = cluster.leader("shard0")
                    cluster.kill("shard0", leader)
                    start = time.perf_counter()
                    cluster.client.write("shard0", {"op": "put_customer",
                                                    "row": [3000 + 3 * trial, "x", "north"]})
                    failover.append([trial, round((time.perf_counter() - start) * 1000)])
                    cluster.start("shard0", leader)
                    time.sleep(1.0)
                # lose a majority of one shard: its writes must stop, the others must continue
                cluster.kill("shard0", 0)
                cluster.kill("shard0", 1)
                cluster.client.timeout = 3.0
                majority = []
                for shard in ("shard0", "shard1"):
                    try:
                        cluster.client.write(shard, {"op": "put_customer",
                                                     "row": [9000 + int(shard[-1]), "x", "north"]})
                        majority.append([shard, "write succeeded"])
                    except Exception:
                        majority.append([shard, "write unavailable"])
    save("m6_scaling.csv", ["shards", "processes", "orders_committed", "orders_per_s"], scaling)
    save("m6_failover.csv", ["trial", "ms_until_next_write"], failover)
    save("m6_majority_loss.csv", ["shard (shard0 lost 2 of 3 replicas)", "result"], majority)


if __name__ == "__main__":
    print(f"{platform.system()} {platform.machine()}, {os.cpu_count()} CPU(s), Python {platform.python_version()}")
    queries_and_transactions()
    scaling_and_failover()
