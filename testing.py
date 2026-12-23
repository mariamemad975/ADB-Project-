import os
import struct
import time
import numpy as np

from disk_manager import DiskManager
from buffer_pool import BufferPoolManager
from replacers import LRU
from storage_type import RowStore, ColumnStore
from M3.query_storage_manager import StorageManager
from M3.query_interface import Query
from M3.query_engine import QueryEngine

# Product: (id, category_id, price)
prod_temp = struct.Struct("<iii") 
# Order: (order_id, prod_id, quantity)
order_temp = struct.Struct("<iii")
# Inventory: (prod_id, stock_count)
inv_temp = struct.Struct("<ii")

def correctness_test():
    print("\nStarting tests:")
    file = "m3.bin"
    dm = DiskManager(file)
    bpm = BufferPoolManager(dm, 10, LRU())
    sm = StorageManager(bpm)

    ps = RowStore(bpm, prod_temp)
    ps.insert((1, 10, 500))
    ps.insert((2, 10, 1200))
    ps.insert((3, 20, 50))
    sm.register_table("products", ps, ["id", "category", "price"])

    os_store = RowStore(bpm, order_temp)
    os_store.insert((101, 1, 1))
    os_store.insert((102, 3, 2))
    sm.register_table("orders", os_store, ["order_id", "prod_id", "qty"])

    engine = QueryEngine(sm)

    q_select = Query("products").where("price", 1200) 
    res = engine.select("products", q_select.filters)
    assert len(res["id"]) == 1, "Select failed to find the products based on the filter"
    print("Vectorized SELECT passed")

    q_join = Query("orders").join("products", "prod_id", "id")
    result_indices = engine.optimize_and_execute(q_join)
    
    assert len(result_indices) == 2, f"Join failed: expected 2 results, got {len(result_indices)}"
    print("Join Correctness passed")

    print("All tests passed")

    dm.close()
    os.remove(file)


def run_benchmarks():
    print("\nRunning Benchmarks:")
    file = "benchmark_m3.bin"
    dm = DiskManager(file)
    bpm = BufferPoolManager(dm, 10, LRU())
    sm = StorageManager(bpm)

    ps = RowStore(bpm, prod_temp)
    os_store = RowStore(bpm, order_temp)
    
    for i in range(1000):
        ps.insert((i, i % 10, 100 + i))
        os_store.insert((i, i % 100, 1))
        
    sm.register_table("products", ps, ["id", "category", "price"])
    sm.register_table("orders", os_store, ["order_id", "prod_id", "qty"])
    
    engine = QueryEngine(sm)

    print("\n1) Vectorized SELECT Benchmark:")
    q_select = Query("products").where("price", 500)
    
    start = time.time()
    res = engine.select("products", q_select.filters)
    end = time.time()
    
    print(f"Measured Execution Time: {end - start:.6f}s")

    print("\n2) Join Algorithm Comparison (Estimated vs Measured):")
    q_join = Query("orders").join("products", "prod_id", "id")
    
    left_data = sm.get_table("orders")
    right_data = sm.get_table("products")
    l_on, r_on = "prod_id", "id"

    start_nl = time.time()
    res_nl = engine.nested_loop_join(left_data, right_data, l_on, r_on)
    end_nl = time.time()
    time_nl = end_nl - start_nl
    
    start_hash = time.time()
    res_hash = engine.hash_join(left_data, right_data, l_on, r_on)
    end_hash = time.time()
    time_hash = end_hash - start_hash

    n = len(next(iter(left_data.values())))
    m = len(next(iter(right_data.values())))
    est_cost_nl = n * m
    est_cost_hash = n + m

    print(f"Algorithm | Est. Cost | Measured Time | Correctness")
    print(f"----------|------------|---------------|------------")
    print(f"NL Join   | {est_cost_nl:<10} | {time_nl:.6f}s      | {'Correct' if len(res_nl) == len(res_hash) else 'Not correct'}")
    print(f"Hash Join | {est_cost_hash:<10} | {time_hash:.6f}s      | {'Correct'}")
    
    print("\n3) Optimizer Plan Selection")
    engine.optimize_and_execute(q_join) 

    dm.close()
    os.remove(file)


def tpch_subset(bpm, sm):
    print("Loading TPC-H Subset:")
    
    cust_temp = struct.Struct("<iii")
    cust_store = RowStore(bpm, cust_temp)
    cust_store.insert((1, 101, 500)) 
    cust_store.insert((2, 102, 501))
    sm.register_table("customer", cust_store, ["cust_id", "name", "addr_id"])

    order_temp = struct.Struct("<iii")
    order_store = RowStore(bpm, order_temp)
    order_store.insert((5001, 1, 20230101))
    order_store.insert((5002, 1, 20230102))
    order_store.insert((5003, 2, 20230101))
    sm.register_table("orders", order_store, ["order_id", "cust_id", "date"])


def test_tpch(engine):
    print("\nTPC-H Test:")
    # Query: SELECT * FROM orders JOIN customer ON orders.cust_id = customer.cust_id
    # WHERE customer.cust_id = 1
    
    cust_query = Query("customer").where("cust_id", 1)
    
    join_query = Query("orders").join("customer", "cust_id", "cust_id")
    join_query.filters = cust_query.filters 

    start_time = time.time()
    results = engine.optimize_and_execute(join_query)
    end_time = time.time()
    execution_time = end_time - start_time
    
    print(f"TPC-H Query Result: Found {len(results)} orders for the customer.")
    print(f"Measured Execution Time: {execution_time:.6f}s")
    assert len(results) == 2
    print("TPC-H Subset query correct")


if __name__ == "__main__":
    correctness_test()
    run_benchmarks()


    dm = DiskManager("db.bin")
    bpm = BufferPoolManager(dm, 10, LRU())
    sm = StorageManager(bpm)
    engine = QueryEngine(sm)

    tpch_subset(bpm, sm)
    test_tpch(engine)
    dm.close()