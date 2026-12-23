"""State machines replicated by Raft.

Every replica applies the same commands in the same order, so apply() must be deterministic:
no clocks, no random numbers. Invalid requests return {"ok": False} and never half-apply.

The Raft log is the write-ahead log here. The M2 engine's files are a materialised copy that is
wiped on restart and rebuilt from the latest snapshot plus the log, so a crash in the middle
of a page write cannot leave a replica inconsistent.
"""
import base64
import math
import shutil

from Pdb import Database
from .vectors import VectorIndex, validate

# table: (columns, layout, indexed columns)
TABLES = {
    "customers": ([("customer_id", "INT"), ("name", "TEXT", 40), ("region", "TEXT", 12)], "row",
                  [("customer_id", "btree")]),
    "products": ([("product_id", "INT"), ("name", "TEXT", 40), ("category", "TEXT", 16),
                  ("price", "FLOAT"), ("image_oid", "TEXT", 16)], "row",
                 [("product_id", "btree"), ("price", "btree")]),
    "inventory": ([("product_id", "INT"), ("stock", "INT")], "row", [("product_id", "btree")]),
    "orders": ([("order_id", "INT"), ("customer_id", "INT"), ("order_date", "TEXT", 10),
                ("total", "FLOAT")], "row", [("order_id", "btree"), ("customer_id", "btree")]),
    # category and order_date are copied into each item so the sales report needs no cross-shard join
    "order_items": ([("order_id", "INT"), ("product_id", "INT"), ("category", "TEXT", 16),
                     ("order_date", "TEXT", 10), ("quantity", "INT"), ("unit_price", "FLOAT")], "column",
                    [("order_id", "btree")]),
}


def _ints_fit(x):
    if isinstance(x, int):
        return -2**63 <= x < 2**63
    if isinstance(x, dict):
        return all(map(_ints_fit, x.values()))
    return all(map(_ints_fit, x)) if isinstance(x, list) else True


class ShardStateMachine:
    """One shard replica: the M2 engine plus two-phase-commit participant state."""

    def __init__(self, path, dim=64, metric="cosine", buffer_frames=256):
        self.path, self.dim, self.metric, self.buffer_frames = path, dim, metric, buffer_frames
        self.db = None
        self._reset()

    def _reset(self):
        self.close()
        shutil.rmtree(self.path, ignore_errors=True)
        self.db = Database(self.path, buffer_frames=self.buffer_frames)
        for name, (columns, layout, indexes) in TABLES.items():
            t = self.db.create_table(name, columns, layout)
            for column, kind in indexes:
                t.create_index(f"{name}_{column}", column, kind)
        self.vectors = VectorIndex(self.dim, self.metric)
        self.pending = {}     # txid -> ops (prepared, waiting for the decision)
        self.locks = {}       # "kind:key" -> txid
        self.finished = {}    # txid -> "commit" | "abort"

    def close(self):
        if self.db is not None:
            self.db.close()
            self.db = None

    # ---- commands
    def apply(self, cmd):
        if not _ints_fit(cmd):
            return {"ok": False, "error": "integer out of 64-bit range"}
        try:
            return getattr(self, "_do_" + cmd["op"])(cmd)
        except (ValueError, TypeError, KeyError) as e:
            return {"ok": False, "vote": False, "error": str(e)}

    def _rows(self, table, column, value):
        return self.db.table(table).select(None, [(column, "=", value)])[0]

    def _do_put_customer(self, c):
        row = c["row"]                       # [customer_id, name, region]
        t = self.db.table("customers")
        row = list(t.schema.coerce(row))
        if self._rows("customers", "customer_id", row[0]):
            return {"ok": False, "error": "customer exists"}
        t.insert(row)
        return {"ok": True}

    def _do_put_product(self, c):
        pid, name, category, price, stock = c["row"]
        if self._rows("products", "product_id", pid):
            return {"ok": False, "error": "product exists"}
        if len(name.encode()) > 40 or len(category.encode()) > 16:
            return {"ok": False, "error": "name or category too long"}
        if not math.isfinite(price) or price < 0 or not isinstance(stock, int) or stock < 0:
            return {"ok": False, "error": "bad price or stock"}
        vec = validate(c["vector"], self.dim, self.metric) if c.get("vector") is not None else None
        products, inventory = self.db.table("products"), self.db.table("inventory")
        product = products.schema.coerce([pid, name, category, price, ""])
        stock_row = inventory.schema.coerce([pid, stock])
        products.insert(list(product))
        inventory.insert(list(stock_row))
        if vec is not None:
            self.vectors.put(pid, vec)
        return {"ok": True}

    def _do_put_image(self, c):
        pid, data = c["product_id"], base64.b64decode(c["data"])
        rows = self._rows("products", "product_id", pid)
        if not rows:
            return {"ok": False, "error": "no such product"}
        if rows[0][4]:
            self.db.objects.delete(rows[0][4])
        oid = self.db.objects.put(data)
        self.db.table("products").update_where([("image_oid", oid)], [("product_id", "=", pid)])
        return {"ok": True}

    # ---- two-phase commit participant
    def _do_prepare(self, c):
        txid, ops = c["txid"], c["ops"]
        if txid in self.finished:          # e.g. recovery aborted it before this message arrived
            return {"ok": True, "vote": self.finished[txid] == "commit"}
        if txid in self.pending:
            return {"ok": True, "vote": True}
        keys, error = [], None
        for op in ops:
            if op["kind"] == "reserve":
                key = f"product:{op['product_id']}"
                rows = self._rows("products", "product_id", op["product_id"])
                stock = self._rows("inventory", "product_id", op["product_id"])
                if not rows:
                    error = "no such product"
                elif rows[0][3] != op["price"]:
                    error = "price changed"
                elif not isinstance(op["quantity"], int) or not 0 < op["quantity"] <= stock[0][1]:
                    error = "insufficient stock"
            else:
                order_id = op["order"][0]
                key = f"order:{order_id}"
                if not self._rows("customers", "customer_id", op["order"][1]):
                    error = "no such customer"
                elif self._rows("orders", "order_id", order_id):
                    error = "order exists"
                else:                      # check now: commit must not be able to fail
                    self.db.table("orders").schema.coerce(op["order"])
                    for item in op["items"]:
                        self.db.table("order_items").schema.coerce(item)
                        if len(item[2].encode()) > 16 or len(item[3].encode()) > 10:
                            error = "item text too long"
                    if len(op["order"][2].encode()) > 10:
                        error = "order date too long"
            if key in self.locks or key in keys:
                error = "locked"           # no-wait: never wait for a lock, so no deadlock
            keys.append(key)
            if error:
                self.finished[txid] = "abort"
                return {"ok": True, "vote": False, "error": error}
        for key in keys:
            self.locks[key] = txid
        self.pending[txid] = ops
        return {"ok": True, "vote": True}

    def _do_commit(self, c):
        txid = c["txid"]
        if txid in self.pending:
            for op in self.pending.pop(txid):
                if op["kind"] == "reserve":
                    pid = op["product_id"]
                    stock = self._rows("inventory", "product_id", pid)[0][1]
                    self.db.table("inventory").update_where(
                        [("stock", stock - op["quantity"])], [("product_id", "=", pid)])
                else:
                    self.db.table("orders").insert(list(op["order"]))
                    for item in op["items"]:
                        self.db.table("order_items").insert(list(item))
            self._release(txid, "commit")
        return {"ok": True}

    def _do_abort(self, c):
        txid = c["txid"]
        if self.finished.get(txid) != "commit":
            self.pending.pop(txid, None)
            self._release(txid, "abort")
        return {"ok": True}

    def _release(self, txid, outcome):
        self.locks = {k: t for k, t in self.locks.items() if t != txid}
        self.finished[txid] = outcome

    # ---- reads (served by the leader after a read-index check)
    def query(self, q):
        return getattr(self, "_q_" + q["q"])(q)

    def _q_product(self, q):
        rows = self._rows("products", "product_id", q["product_id"])
        if not rows:
            return None
        pid, name, category, price, oid = rows[0]
        return {"product_id": pid, "name": name, "category": category, "price": price,
                "stock": self._rows("inventory", "product_id", pid)[0][1], "has_image": bool(oid)}

    def _q_image(self, q):
        rows = self._rows("products", "product_id", q["product_id"])
        if not rows or not rows[0][4]:
            return None
        return base64.b64encode(self.db.objects.get(rows[0][4])).decode()

    def _q_price_range(self, q):
        rows, _ = self.db.table("products").select(
            ["price", "product_id"], [("price", ">=", q["lo"]), ("price", "<=", q["hi"])])
        return sorted(list(r) for r in rows)

    def _q_orders_of(self, q):
        orders, _ = self.db.table("orders").select(None, [("customer_id", "=", q["customer_id"])])
        return [{"order_id": o, "date": d, "total": total,
                 "items": sorted([r[1], r[4], r[5]] for r in self._rows("order_items", "order_id", o))}
                for o, _c, d, total in sorted(orders)]

    def _q_revenue(self, q):
        rows, _ = self.db.table("order_items").select(
            ["category", "quantity", "unit_price"],
            [("order_date", ">=", q["start"]), ("order_date", "<=", q["end"])])
        out = {}
        for category, qty, price in rows:
            out[category] = out.get(category, 0.0) + qty * price
        return out

    def _q_vector_topk(self, q):
        return self.vectors.search(q["vector"], q["k"])

    def _q_totals(self, q):
        """Used by the invariant checks."""
        stock = {r[0]: r[1] for _, r in self.db.table("inventory").store.scan_columns([0, 1])}
        sold = {}
        for _, (pid, qty) in self.db.table("order_items").store.scan_columns([1, 4]):
            sold[pid] = sold.get(pid, 0) + qty
        return {"stock": sorted(stock.items()), "sold": sorted(sold.items()),
                "pending": sorted(self.pending)}

    # ---- snapshots: a logical dump, independent of page layout
    def snapshot(self):
        tables = {name: [list(r) for _, r in self.db.table(name).store.scan_columns(None)] for name in TABLES}
        images = {str(r[0]): base64.b64encode(self.db.objects.get(r[4])).decode()
                  for r in tables["products"] if r[4]}
        return {"tables": tables, "images": images,
                "vectors": [[k, v] for k, v in self.vectors.vectors.items()],
                "pending": dict(self.pending), "locks": dict(self.locks), "finished": dict(self.finished)}

    def restore(self, s):
        self._reset()
        for name, rows in s["tables"].items():
            t = self.db.table(name)
            for row in rows:
                if name == "products":
                    row = row[:4] + [""]
                t.insert(row)
        for pid, data in s["images"].items():
            self._do_put_image({"product_id": int(pid), "data": data})
        for key, vec in s["vectors"]:
            self.vectors.put(key, vec)
        self.pending = dict(s["pending"])
        self.locks = dict(s["locks"])
        self.finished = dict(s["finished"])


class CoordinatorStateMachine:
    """The replicated transaction log of the 2PC coordinator. The first decision wins."""

    def __init__(self):
        self.txns = {}      # txid -> {"parts": {...}, "decision": None|"commit"|"abort", "done": bool}
        self.orders = {}    # order_id -> txid; order ids are unique across all shards

    def apply(self, c):
        op, txid = c["op"], c["txid"]
        if op == "tx_begin":
            if self.orders.setdefault(str(c["order_id"]), txid) != txid:
                return {"ok": False, "error": "order exists"}
            self.txns.setdefault(txid, {"parts": c["parts"], "decision": None, "done": False})
        elif op == "tx_decide":
            t = self.txns[txid]
            t["decision"] = t["decision"] or c["decision"]
            if t["decision"] == "abort":        # the id may be used again
                self.orders = {o: x for o, x in self.orders.items() if x != txid}
        elif op == "tx_done":
            self.txns[txid]["done"] = True
            self.txns[txid]["parts"] = dict.fromkeys(self.txns[txid]["parts"], [])
        return {"ok": True, "decision": self.txns[txid]["decision"]}

    def query(self, q):
        return {t: v for t, v in self.txns.items() if not v["done"]}

    def snapshot(self):
        return {"txns": self.txns, "orders": self.orders}

    def restore(self, s):
        self.txns = {t: dict(v) for t, v in s["txns"].items()}
        self.orders = dict(s["orders"])

    def close(self):
        pass
