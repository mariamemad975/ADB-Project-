"""Real cluster demo: 3 shards + 1 coordinator group, 3 processes each, on localhost.
Kills leader processes with SIGKILL between orders, then checks the data."""
import os
import random
import sys
import time

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from dist.local import LocalCluster                 # noqa: E402
from dist.router import Router, Unavailable         # noqa: E402

SHARDS, DIM, PRODUCTS, STOCK = 3, 8, 30, 50


def main():
    with LocalCluster(shards=SHARDS, dim=DIM) as cluster:
        router = Router(cluster.client, SHARDS)
        rng = random.Random(1)
        print(f"cluster up: {len(cluster.procs)} processes")
        for c in range(10):
            router.add_customer(c, f"customer{c}", "north")
        for p in range(PRODUCTS):
            router.add_product(p, f"product{p}", ["books", "toys"][p % 2], 5 + p, STOCK,
                               [rng.gauss(0, 1) for _ in range(DIM)])
        query = [rng.gauss(0, 1) for _ in range(DIM)]
        before = router.vector_search(query, 5)

        committed = aborted = unknown = 0
        for oid in range(120):
            if oid in (30, 60, 90):
                g = {30: "shard0", 60: "tm", 90: "shard1"}[oid]
                i = cluster.leader(g)
                cluster.kill(g, i)
                t = time.time()
                new = cluster.leader(g)
                print(f"order {oid}: killed leader {g}/{i} -> new leader {g}/{new} after {time.time() - t:.2f}s")
            if oid == 75:
                cluster.start(*cluster.dead()[0])
                print("order 75: restarted one killed node")
            try:
                r = router.create_order(oid, oid % 10, "2026-12-23",
                                        [(rng.randrange(PRODUCTS), rng.randint(1, 3))])
                committed += r["committed"]
                aborted += not r["committed"]
            except Unavailable:
                unknown += 1
        router.recover()

        totals = [cluster.client.read(g, {"q": "totals"}) for g in router.shards()]
        stock = {p: n for t in totals for p, n in t["stock"]}
        sold = {}
        for t in totals:
            for p, n in t["sold"]:
                sold[p] = sold.get(p, 0) + n
        ok = all(stock[p] >= 0 and stock[p] + sold.get(p, 0) == STOCK for p in range(PRODUCTS))
        stuck = sum(len(t["pending"]) for t in totals)
        print(f"orders: {committed} committed, {aborted} aborted, {unknown} unknown")
        print(f"invariant stock + sold == {STOCK} for every product: {ok}")
        print(f"prepared transactions left open: {stuck}")
        print(f"vector search identical before and after failures: {router.vector_search(query, 5) == before}")
        if not (ok and stuck == 0):
            raise SystemExit("FAILED")


if __name__ == "__main__":
    main()
