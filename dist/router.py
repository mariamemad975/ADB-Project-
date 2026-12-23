"""Query router + 2PC coordinator. It keeps no durable state of its own, so it can die at any point.

`cluster` supplies two calls:  write(group, cmd) -> result   and   read(group, query) -> result.
Both raise Unavailable when no majority of the group answers in time.
"""
import base64
import heapq
import uuid
from concurrent.futures import ThreadPoolExecutor

from .vectors import METRICS  # noqa: F401  (re-exported for callers)

COORDINATOR = "tm"


class Unavailable(Exception):
    """Timed out. For a write this means the outcome is UNKNOWN, not that it failed."""


class CrashInjected(Exception):
    pass


class Router:
    def __init__(self, cluster, num_shards, crash_at=None):
        self.cluster, self.n = cluster, num_shards
        self.crash_at = crash_at      # test hook: "after_prepare" | "after_decision" | "mid_commit"

    # ---- partitioning: fixed modulo on the integer key
    def shard(self, key):
        return f"shard{key % self.n}"

    def shards(self):
        return [f"shard{i}" for i in range(self.n)]

    def _scatter(self, query):
        if not getattr(self.cluster, "parallel", False):     # the simulator is single-threaded
            return [self.cluster.read(g, query) for g in self.shards()]
        with ThreadPoolExecutor(self.n) as pool:
            return list(pool.map(lambda g: self.cluster.read(g, query), self.shards()))

    # ---- single-shard writes
    def add_customer(self, customer_id, name, region):
        return self.cluster.write(self.shard(customer_id),
                                  {"op": "put_customer", "row": [customer_id, name, region]})

    def add_product(self, product_id, name, category, price, stock, vector=None):
        return self.cluster.write(self.shard(product_id), {
            "op": "put_product", "row": [product_id, name, category, float(price), stock],
            "vector": None if vector is None else [float(x) for x in vector]})

    def put_image(self, product_id, data):
        return self.cluster.write(self.shard(product_id), {
            "op": "put_image", "product_id": product_id, "data": base64.b64encode(data).decode()})

    # ---- distributed transaction: create an order and update inventory together
    def create_order(self, order_id, customer_id, order_date, lines):
        """lines: [(product_id, quantity)]. Returns {"committed": bool, "txid":..., "error":...}."""
        if not lines:
            raise ValueError("an order needs at least one line")
        wanted = {}
        for pid, qty in lines:
            if not isinstance(qty, int) or qty <= 0:
                raise ValueError("quantity must be a positive integer")
            wanted[pid] = wanted.get(pid, 0) + qty
        txid = uuid.uuid4().hex
        parts, items, total = {}, [], 0.0
        for pid, qty in sorted(wanted.items()):
            p = self.get_product(pid)
            if p is None:
                return {"committed": False, "txid": txid, "error": "no such product"}
            total += qty * p["price"]
            items.append([order_id, pid, p["category"], order_date, qty, p["price"]])
            parts.setdefault(self.shard(pid), []).append(
                {"kind": "reserve", "product_id": pid, "quantity": qty, "price": p["price"]})
        parts.setdefault(self.shard(customer_id), []).append(
            {"kind": "order", "order": [order_id, customer_id, order_date, total], "items": items})

        begun = self.cluster.write(COORDINATOR, {"op": "tx_begin", "txid": txid,
                                                  "order_id": order_id, "parts": parts})
        if not begun["ok"]:
            return {"committed": False, "txid": txid, "error": begun["error"]}
        decision, error = "commit", None
        try:
            for group, ops in parts.items():
                r = self.cluster.write(group, {"op": "prepare", "txid": txid, "ops": ops})
                if not r.get("vote"):
                    decision, error = "abort", r.get("error", "rejected")
                    break
        except Unavailable:
            decision, error = "abort", "participant unavailable"
        self._maybe_crash("after_prepare")
        decision = self._decide(txid, decision)
        self._maybe_crash("after_decision")
        self._finish(txid, decision, parts)
        return {"committed": decision == "commit", "txid": txid,
                "error": None if decision == "commit" else error or "aborted by recovery"}

    def _decide(self, txid, wanted):
        return self.cluster.write(COORDINATOR, {"op": "tx_decide", "txid": txid, "decision": wanted})["decision"]

    def _finish(self, txid, decision, parts):
        complete = True
        for group in parts:
            try:
                self.cluster.write(group, {"op": decision, "txid": txid})
            except Unavailable:
                complete = False        # stays open in the coordinator log; recover() retries
            self._maybe_crash("mid_commit")
        if complete:
            try:
                self.cluster.write(COORDINATOR, {"op": "tx_done", "txid": txid})
            except Unavailable:
                pass

    def _maybe_crash(self, point):
        if self.crash_at == point:
            raise CrashInjected(point)

    def recover(self):
        """Finish every transaction a dead router left behind. Safe to run at any time, repeatedly.
        An undecided transaction is aborted (a live router that loses this race sees "abort")."""
        open_txns = self.cluster.read(COORDINATOR, {"q": "open"})
        for txid, t in open_txns.items():
            decision = t["decision"] or self._decide(txid, "abort")
            self._finish(txid, decision, t["parts"])
        return len(open_txns)

    # ---- reads
    def get_product(self, product_id):
        return self.cluster.read(self.shard(product_id), {"q": "product", "product_id": product_id})

    def get_image(self, product_id):
        data = self.cluster.read(self.shard(product_id), {"q": "image", "product_id": product_id})
        return None if data is None else base64.b64decode(data)

    def orders_of(self, customer_id):
        return self.cluster.read(self.shard(customer_id), {"q": "orders_of", "customer_id": customer_id})

    def price_range(self, lo, hi):
        parts = self._scatter({"q": "price_range", "lo": lo, "hi": hi})
        return [(pid, price) for price, pid in heapq.merge(*parts)]

    def revenue_by_category(self, start, end):
        """Dates are ISO strings (YYYY-MM-DD), inclusive."""
        total = {}
        for part in self._scatter({"q": "revenue", "start": start, "end": end}):
            for category, value in part.items():
                total[category] = total.get(category, 0.0) + value
        return total

    def vector_search(self, vector, k=10):
        """Exact: the global top k is always contained in the union of each shard's top k."""
        parts = self._scatter({"q": "vector_topk", "vector": [float(x) for x in vector], "k": k})
        return [(pid, dist) for dist, pid in list(heapq.merge(*parts))[:k]]
