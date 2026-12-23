"""M5 timings on a real localhost cluster. Writes results/m5_*.csv."""
import csv
import os
import platform
import random
import statistics
import sys
import time
from concurrent.futures import ThreadPoolExecutor

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, ROOT)
from dist.local import LocalCluster                 # noqa: E402
from dist.router import Router                      # noqa: E402
from dist.vectors import full_scan                  # noqa: E402

DIM, K = 64, 10
SIZES, SHARD_COUNTS = (1000, 5000, 10000), (1, 3)


def ms(samples):
    s = sorted(samples)
    return round(statistics.median(s) * 1000, 2), round(s[int(0.95 * (len(s) - 1))] * 1000, 2)


def timed(fn, n):
    out = []
    for i in range(n):
        t = time.perf_counter()
        fn(i)
        out.append(time.perf_counter() - t)
    return out


def save(name, header, rows):
    with open(os.path.join(ROOT, "results", name), "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)
    print(f"\n{name}\n" + "\n".join(" | ".join(map(str, r)) for r in [header] + rows))


def main():
    print(f"{platform.system()} {platform.machine()}, {os.cpu_count()} CPUs, python {platform.python_version()}")
    search, txn, failover = [], [], []
    for shards in SHARD_COUNTS:
        with LocalCluster(shards=shards, dim=DIM) as cluster:
            router = Router(cluster.client, shards)
            rng = random.Random(1)
            vectors, loaded = {}, 0
            queries = [[rng.gauss(0, 1) for _ in range(DIM)] for _ in range(30)]
            for size in SIZES:
                for p in range(loaded, size):
                    vectors[p] = [rng.gauss(0, 1) for _ in range(DIM)]
                with ThreadPoolExecutor(32) as pool:
                    list(pool.map(lambda p: router.add_product(p, f"p{p}", "books", 10, 10**6, vectors[p]),
                                  range(loaded, size)))
                loaded = size
                router.vector_search(queries[0], K)          # build the matrices once
                p50, p95 = ms(timed(lambda i: router.vector_search(queries[i], K), len(queries)))
                scan = timed(lambda i: full_scan(vectors, queries[i], K), 5)
                exact = all([p for p, _ in router.vector_search(q, K)] == [i for _, i in full_scan(vectors, q, K)]
                            for q in queries[:5])
                search.append([shards, size, DIM, K, p50, p95, ms(scan)[0], exact])

            for c in range(shards):
                router.add_customer(c, "c", "north")
            # customer c and product c share shard c % shards
            kinds = [("same shard", lambda i: i % shards)]
            if shards > 1:
                kinds.append(("two shards", lambda i: (i + 1) % shards))
            for n_kind, (label, product) in enumerate(kinds):
                def order(i):
                    r = router.create_order(n_kind * 1000 + i, i % shards, "2026-12-23", [(product(i), 1)])
                    assert r["committed"], r
                txn.append([shards, label, 100, *ms(timed(order, 100))])

            if shards == 3:
                for trial in range(5):
                    leader = cluster.leader("shard0")
                    cluster.kill("shard0", leader)
                    t = time.perf_counter()
                    cluster.client.write("shard0", {"op": "put_customer",
                                                    "row": [3000 + 3 * trial, "x", "north"]})
                    failover.append([trial + 1, round((time.perf_counter() - t) * 1000)])
                    cluster.start("shard0", leader)
                    time.sleep(1.0)

    save("m5_vector_search.csv",
         ["shards", "vectors", "dim", "k", "p50_ms", "p95_ms", "pure_python_full_scan_ms", "matches_full_scan"], search)
    save("m5_transactions.csv", ["shards", "order_type", "orders", "p50_ms", "p95_ms"], txn)
    save("m5_failover.csv", ["trial", "ms_until_next_write_succeeds"], failover)


if __name__ == "__main__":
    main()
