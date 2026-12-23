import os, random, shutil, sys, tempfile, unittest
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from dist.sim import SimCluster
from dist.router import Unavailable, CrashInjected
from dist.raft import RaftStorage, LEADER
from dist.vectors import full_scan

DIM, STOCK = 8, 20


def vec(rng):
    return [rng.gauss(0, 1) for _ in range(DIM)]


class Base(unittest.TestCase):
    def cluster(self, **kw):
        self.dir = tempfile.mkdtemp()
        c = SimCluster(self.dir, dim=DIM, **kw)
        self.addCleanup(shutil.rmtree, self.dir, ignore_errors=True)
        self.addCleanup(c.close)
        return c

    def load(self, c, products=12, customers=6, seed=7):
        rng, r = random.Random(seed), c.router()
        for i in range(customers):
            self.assertTrue(r.add_customer(i, f"c{i}", "north")["ok"])
        vectors = {}
        for p in range(products):
            vectors[p] = vec(rng)
            r.add_product(p, f"p{p}", ["books", "toys", "garden"][p % 3], 10 + p, STOCK, vectors[p])
        return r, vectors

    def check_invariants(self, c, router, products=12):
        totals = [c.read(g, {"q": "totals"}) for g in router.shards()]
        stock = {p: n for t in totals for p, n in t["stock"]}
        sold = {}
        for t in totals:
            self.assertEqual(t["pending"], [])
            for p, n in t["sold"]:
                sold[p] = sold.get(p, 0) + n
        for p in range(products):
            self.assertGreaterEqual(stock[p], 0)
            self.assertEqual(stock[p] + sold.get(p, 0), STOCK, f"product {p}")

    def check_replicas_identical(self, c):
        c.drop = 0.0
        c.isolated.clear()
        c.tick(300)
        for g in c.groups:
            states = []
            for i in range(c.replicas):
                s = c.nodes[(g, i)].sm.snapshot()
                if "tables" in s:
                    s["tables"] = {k: sorted(v, key=repr) for k, v in s["tables"].items()}
                    for row in s["tables"]["products"]:
                        row[4] = bool(row[4])          # object ids depend on allocation order
                    s["vectors"] = sorted(s["vectors"])
                states.append(s)
            self.assertEqual(states[0], states[1], g)
            self.assertEqual(states[0], states[2], g)


class RaftTests(Base):
    def test_one_leader_and_failover(self):
        c = self.cluster()
        old = c.leader("shard0")
        self.assertEqual(sum(n.role == LEADER for (g, _), n in c.nodes.items() if g == "shard0"), 1)
        c.crash("shard0", old.id)
        new = c.leader("shard0")
        self.assertNotEqual(new.id, old.id)
        self.assertGreater(new.term, old.term)

    def test_minority_partition_cannot_commit_and_catches_up(self):
        c = self.cluster()
        r = c.router()
        old = c.leader("shard0")
        c.tick(10)                                           # let the leader commit its first entry
        c.isolated.add(("shard0", old.id))
        index, _ = old.propose({"op": "put_customer", "row": [999, "lost", "x"]})
        r.add_customer(3, "kept", "y")                       # majority side keeps working
        self.assertLess(old.commit_index, index)
        ticket = old.start_read()                            # nor may it serve a stale read
        self.assertIsNotNone(ticket)                         # it still believes it is the leader
        c.tick(30)
        self.assertFalse(old.read_ready(ticket))
        c.isolated.clear()
        self.check_replicas_identical(c)
        names = [row[1] for row in c.nodes[("shard0", old.id)].sm.snapshot()["tables"]["customers"]]
        self.assertEqual(names, ["kept"])

    def test_no_majority_means_unavailable_and_restart_recovers(self):
        c = self.cluster(timeout_ticks=150)
        r = c.router()
        r.add_customer(0, "before", "n")
        c.crash("shard0", 0)
        c.crash("shard0", 1)
        with self.assertRaises(Unavailable):
            r.add_customer(3, "nope", "n")
        c.start("shard0", 0)
        c.start("shard0", 1)
        r.add_customer(6, "after", "n")
        self.assertEqual(c.read("shard0", {"q": "orders_of", "customer_id": 0}), [])
        self.check_replicas_identical(c)

    def test_full_cluster_restart_keeps_committed_data(self):
        c = self.cluster()
        r, _ = self.load(c)
        self.assertTrue(r.create_order(1, 1, "2026-01-05", [(2, 3), (4, 1)])["committed"])
        for key in list(c.nodes):
            c.crash(*key)
        for g in c.groups:
            for i in range(3):
                c.start(g, i)
        self.assertEqual(r.orders_of(1)[0]["items"], [[2, 3, 12.0], [4, 1, 14.0]])
        self.assertEqual(r.get_product(2)["stock"], STOCK - 3)

    def test_snapshot_brings_lagging_node_up_to_date(self):
        c = self.cluster(snapshot_every=10)
        r, _ = self.load(c)
        lag = (c.leader("shard0").id + 1) % 3
        c.crash("shard0", lag)
        r.put_image(0, b"\x89PNG" * 3000)
        for i in range(30):
            r.create_order(100 + i, i % 6, "2026-02-01", [(i % 12, 1)])
        c.start("shard0", lag)
        self.check_replicas_identical(c)
        self.assertGreater(c.nodes[("shard0", lag)].snap_index, 0)
        self.check_invariants(c, r)

    def test_torn_log_record_is_discarded(self):
        d = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, d)
        s = RaftStorage(d, fsync=False)
        s.append(1, [(1, {"op": "a"}), (1, {"op": "b"})])
        with open(s.log_path, "a") as f:
            f.write('[3, 1, {"op":')
        self.assertEqual(len(s.load()[2]), 2)
        s.append(3, [(1, {"op": "c"})])
        self.assertEqual(len(s.load()[2]), 3)


class TransactionTests(Base):
    def test_commit_across_shards_and_abort_is_atomic(self):
        c = self.cluster()
        r, _ = self.load(c)
        self.assertTrue(r.create_order(1, 0, "2026-03-01", [(1, 2), (2, 2)])["committed"])
        bad = r.create_order(2, 0, "2026-03-01", [(1, 1), (2, STOCK)])
        self.assertEqual((bad["committed"], bad["error"]), (False, "insufficient stock"))
        self.assertEqual(r.get_product(1)["stock"], STOCK - 2)
        self.assertEqual(len(r.orders_of(0)), 1)
        self.assertFalse(r.create_order(1, 0, "2026-03-01", [(3, 1)])["committed"])     # duplicate id
        self.assertEqual(r.create_order(1, 1, "2026-03-01", [(3, 1)])["error"], "order exists")  # other shard
        self.assertTrue(r.create_order(2, 1, "2026-03-01", [(3, 1)])["committed"])    # aborted id is free
        self.assertFalse(r.create_order(2**70, 0, "2026-03-01", [(3, 1)])["committed"])
        self.assertFalse(r.create_order(3, 77, "2026-03-01", [(3, 1)])["committed"])    # unknown customer
        self.check_invariants(c, r)

    def test_router_crash_at_every_point(self):
        for point, expect in (("after_prepare", 0), ("after_decision", 1), ("mid_commit", 1)):
            with self.subTest(point=point):
                c = self.cluster()
                r, _ = self.load(c)
                with self.assertRaises(CrashInjected):
                    c.router(crash_at=point).create_order(1, 0, "2026-03-01", [(1, 2), (2, 2)])
                if point != "mid_commit":       # locks are still held while in doubt
                    self.assertEqual(r.create_order(2, 1, "2026-03-01", [(1, 1)])["error"], "locked")
                self.assertEqual(r.recover(), 1)
                self.assertEqual(r.recover(), 0)
                self.assertEqual(len(r.orders_of(0)), expect)
                self.check_invariants(c, r)

    def test_participant_without_majority_aborts_everywhere(self):
        c = self.cluster(timeout_ticks=150)
        r, _ = self.load(c)
        c.crash("shard2", 0)
        c.crash("shard2", 1)
        with self.assertRaises(Unavailable):                  # cannot even read the price
            r.create_order(1, 0, "2026-03-01", [(1, 1), (2, 1)])
        r.get_product = lambda pid: {"price": 10.0 + pid, "category": "books"}   # price already known
        res = r.create_order(2, 0, "2026-03-01", [(1, 1), (2, 1)])
        self.assertFalse(res["committed"])
        c.start("shard2", 0)
        c.start("shard2", 1)
        self.assertEqual(r.recover(), 1)
        del r.get_product
        self.check_invariants(c, r)

    def test_first_decision_wins(self):
        c = self.cluster()
        c.write("tm", {"op": "tx_begin", "txid": "t1", "order_id": 1, "parts": {}})
        first = c.write("tm", {"op": "tx_decide", "txid": "t1", "decision": "commit"})
        late = c.write("tm", {"op": "tx_decide", "txid": "t1", "decision": "abort"})
        self.assertEqual((first["decision"], late["decision"]), ("commit", "commit"))

    def test_prepare_arriving_after_abort_takes_no_locks(self):
        c = self.cluster()
        self.load(c)
        ops = [{"kind": "reserve", "product_id": 0, "quantity": 1, "price": 10.0}]
        c.write("shard0", {"op": "abort", "txid": "late"})
        self.assertFalse(c.write("shard0", {"op": "prepare", "txid": "late", "ops": ops})["vote"])
        self.assertEqual(c.read("shard0", {"q": "totals"})["pending"], [])

    def test_random_faults(self):
        for seed in range(int(os.environ.get("M5_SEEDS", "4"))):
            with self.subTest(seed=seed):
                self.chaos(seed)

    def chaos(self, seed):
        rng = random.Random(seed)
        c = self.cluster(seed=seed, snapshot_every=15, max_delay=3, timeout_ticks=250)
        r, _ = self.load(c)
        c.drop = 0.05
        down, acked, rejected = [], set(), set()
        for oid in range(60):
            roll = rng.random()
            if roll < 0.10 and len(down) < 2:
                key = rng.choice(sorted(c.nodes))
                if not any(g == key[0] for g, _ in down):     # keep a majority per group
                    c.crash(*key)
                    down.append(key)
            elif roll < 0.20 and down:
                c.start(*down.pop(0))
            elif roll < 0.25:
                key = rng.choice(sorted(c.nodes))
                if not any(g == key[0] for g, _ in down):
                    c.isolated = {key}
            elif roll < 0.35:
                c.isolated = set()
            crash = rng.choice([None] * 8 + ["after_prepare", "after_decision", "mid_commit"])
            router = c.router(crash_at=crash)
            cust = rng.randrange(6)
            try:
                res = router.create_order(oid, cust, "2026-04-01",
                                          [(rng.randrange(12), rng.randint(1, 4)) for _ in range(2)])
                (acked if res["committed"] else rejected).add((cust, oid))
            except CrashInjected:
                pass
            except Unavailable:
                pass
            if rng.random() < 0.15:
                try:
                    r.recover()
                except Unavailable:
                    pass
        for key in down:
            c.start(*key)
        c.drop = 0.0
        c.isolated = set()
        r.recover()
        self.check_invariants(c, r)
        present = {(cust, o["order_id"]) for cust in range(6) for o in r.orders_of(cust)}
        self.assertLessEqual(acked, present)              # acknowledged orders are never lost
        self.assertFalse(rejected & present)              # rejected orders never appear
        self.check_replicas_identical(c)
        c.close()                                         # many seeds: do not pile up open files
        shutil.rmtree(c.path, ignore_errors=True)


class QueryTests(Base):
    def test_vector_search_equals_full_scan(self):
        for metric in ("cosine", "euclidean"):
            for shards in (1, 3, 5):
                with self.subTest(metric=metric, shards=shards):
                    c = self.cluster(shards=shards, metric=metric)
                    r, vectors = self.load(c, products=60)
                    r.add_product(100, "twin", "toys", 1, 1, vectors[5])     # exact tie
                    vectors[100] = vectors[5]
                    rng = random.Random(3)
                    for q in [vectors[5]] + [vec(rng) for _ in range(5)]:
                        for k in (1, 7, 100):
                            got = r.vector_search(q, k)
                            want = full_scan(vectors, q, k, metric)
                            self.assertEqual([p for p, _ in got], [i for _, i in want])
                            for (_, d), (w, _) in zip(got, want):
                                self.assertAlmostEqual(d, w, places=9)

    def test_bad_vectors_are_rejected(self):
        c = self.cluster()
        r = c.router()
        for bad in ([1.0] * 3, [0.0] * DIM, [float("nan")] + [1.0] * (DIM - 1)):
            self.assertFalse(r.add_product(1, "x", "toys", 1, 1, bad)["ok"])
        self.assertIsNone(r.get_product(1))

    def test_report_range_and_images(self):
        c = self.cluster()
        r, _ = self.load(c)
        r.create_order(1, 0, "2026-01-10", [(0, 2), (1, 1)])
        r.create_order(2, 1, "2026-02-10", [(3, 1)])
        r.create_order(3, 2, "2026-03-10", [(2, 1)])
        self.assertEqual(r.revenue_by_category("2026-01-01", "2026-02-28"),
                         {"books": 2 * 10 + 13.0, "toys": 11.0})
        self.assertEqual(r.price_range(12, 15), [(2, 12.0), (3, 13.0), (4, 14.0), (5, 15.0)])
        blob = os.urandom(30000)
        r.put_image(4, blob)
        r.put_image(4, blob[::-1])
        self.assertEqual(r.get_image(4), blob[::-1])
        self.assertIsNone(r.get_image(5))


if __name__ == "__main__":
    unittest.main()
