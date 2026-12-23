"""M6 demo: every milestone in one run.   python demo/m6_demo.py"""
import os
import shutil
import subprocess
import sys
import tempfile

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, ROOT)
from M3.query_interface import Query    # noqa: E402
from system import System               # noqa: E402


def title(text):
    print(f"\n=== {text} ===", flush=True)


def main():
    path = tempfile.mkdtemp(prefix="m6_")
    s = System(path)

    title("M1 + M2: storage, indexes, object store")
    db = s.db
    db.execute("CREATE TABLE products (id INT, name TEXT(20), price FLOAT) USING ROW")
    db.execute("CREATE TABLE orders (order_id INT, prod_id INT, qty INT) USING COLUMN")
    db.execute("CREATE INDEX ix_id ON products (id) USING BTREE")
    db.execute("INSERT INTO products VALUES (1, 'pen', 2.5), (2, 'book', 12.0), (3, 'ball', 7.0)")
    db.execute("INSERT INTO orders VALUES (101, 1, 4), (102, 3, 1), (103, 1, 2)")
    print(db.execute("SELECT * FROM products WHERE id = 2"))
    image = db.objects.put(b"fake image" * 1000)
    print(f"object store: {len(db.objects.get(image))} bytes read back")
    print("buffer pool:", db.pool.stats())

    title("M3: query engine (join with plan selection)")
    pairs = s.queries.optimize_and_execute(Query("orders").join("products", "prod_id", "id"))
    assert len(pairs) == 3
    print(f"join returned {len(pairs)} row pairs")

    title("M4: transactions, isolation, recovery")
    tm = s.tm
    tm.begin("T1")
    tm.begin("T2", "REPEATABLE_READ")
    tm.write("T1", "products", 1, {"id": 2, "name": "book", "price": 15.0})
    print("T2 sees before commit:", tm.read("T2", "products", 1)["price"])
    tm.commit("T1")
    print("T2 sees after commit: ", tm.read("T2", "products", 1)["price"], "(snapshot kept)")
    tm.begin("T3")
    tm.write("T3", "products", 0, {"id": 1, "name": "pen", "price": 99.0})
    s.close()                                   # T3 never commits: treated as a crash
    s = System(path)
    price = s.queries.select("products", [])["price"]
    assert list(price) == [2.5, 15.0, 7.0]
    print("after restart, prices:", price.tolist(), "(T1 kept, T3 discarded)")
    s.close()
    shutil.rmtree(path)

    title("M5: 3 shards, replication, two-phase commit, leader failures")
    subprocess.run([sys.executable, os.path.join(ROOT, "demo", "m5_cluster_demo.py")], check=True)


if __name__ == "__main__":
    main()
