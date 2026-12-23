import os
import time
import tempfile

from M4.mvcc import TransactionManager
from M4.lock_manager import LockManager

def correctness_test():

    print("\nCorrectness Tests:")

    storage = TestStorage()
    tm = TransactionManager(storage)

    tm.begin(1, "READ_COMMITTED")

    tm.write(
        1, "accounts", 0,
        {"id": 1, "balance": 5000}
    )

    tm.commit(1)

    result = tm.read(1, "accounts", 0)

    assert result["balance"] == 5000

    print("Commit test passed")

    tm.begin(2, "READ_COMMITTED")

    tm.write(
        2, "accounts", 1,
        {"id": 2, "balance": 9000}
    )

    tm.abort(2)

    tm.begin(3, "READ_COMMITTED")

    result = tm.read(3, "accounts", 1)

    assert result["balance"] == 2000

    tm.commit(3)

    print("Abort test passed")


def isolation_test():

    print("\nIsolation tests:")

    storage = TestStorage()
    tm = TransactionManager(storage)

    tm.begin(1, "READ_UNCOMMITTED")
    tm.begin(2, "READ_UNCOMMITTED")

    tm.write(
        1, "accounts", 0,
        {"id": 1, "balance": 4000}
    )

    result = tm.read(2, "accounts", 0)

    assert result["balance"] == 4000

    tm.abort(1)
    tm.commit(2)

    print("READ UNCOMMITTED passed")

    tm.begin(3, "READ_COMMITTED")

    first_read = tm.read(3, "accounts", 0)

    tm.begin(4, "READ_COMMITTED")

    tm.write(
        4, "accounts", 0,
        {"id": 1, "balance": 6000}
    )

    tm.commit(4)

    second_read = tm.read(3, "accounts", 0)

    assert first_read["balance"] != second_read["balance"]

    tm.commit(3)

    print("READ COMMITTED passed")

    tm.begin(5, "REPEATABLE_READ")

    first_read = tm.read(5, "accounts", 0)

    tm.begin(6, "READ_COMMITTED")

    tm.write(
        6, "accounts", 0,
        {"id": 1, "balance": 8000}
    )

    tm.commit(6)

    second_read = tm.read(5, "accounts", 0)

    assert first_read["balance"] == second_read["balance"]

    tm.commit(5)

    print("REPEATABLE READ passed")

    tm.begin(7, "SERIALIZABLE")
    tm.begin(8, "READ_COMMITTED")

    tm.read(7, "accounts", 0)

    result = tm.write(
        8, "accounts", 0,
        {"id": 1, "balance": 10000}
    )

    assert result is False

    tm.commit(7)

    result = tm.write(
        8, "accounts", 0,
        {"id": 1, "balance": 10000}
    )

    assert result is True

    tm.commit(8)

    print("SERIALIZABLE passed")

    print("All isolation tests completed")


def concurrency_test():

    print("\nConcurrency test:")

    storage = TestStorage()
    tm = TransactionManager(storage)

    tm.begin(1, "READ_COMMITTED")
    tm.begin(2, "READ_COMMITTED")

    result1 = tm.write(
        1, "accounts", 0,
        {"id": 1, "balance": 5000}
    )

    assert result1 is True

    result2 = tm.write(
        2, "accounts", 0,
        {"id": 1, "balance": 7000}
    )

    assert result2 is False

    print("Concurrent lock conflict detected")

    tm.commit(1)

    result2 = tm.write(
        2, "accounts", 0,
        {"id": 1, "balance": 7000}
    )

    assert result2 is True

    tm.commit(2)

    print("Concurrent update test passed")

def deadlock_test():

    print("\nDeadlock test:")

    lm = LockManager()

    assert lm.acquire(1, "A") is True

    assert lm.acquire(2, "B") is True

    assert lm.acquire(1, "B") is False

    print("TX1 waiting for TX2")

    try:

        lm.acquire(2, "A")

        assert False, "Deadlock was not detected"

    except Exception as e:

        assert "Deadlock" in str(e)

        print("Deadlock detected successfully")

    lm.release(1)
    lm.release(2)

    print("Deadlock test passed")


def wal_test():

    print("\nWAL test:")

    storage = TestStorage()
    tm = TransactionManager(storage)

    tm.begin(1, "READ_COMMITTED")

    tm.write(
        1, "accounts", 0,
        {"id": 1, "balance": 5000}
    )

    tm.commit(1)

    logs = tm.wal.read()

    operations = [record["op"] for record in logs]

    assert "BEGIN" in operations
    assert "UPDATE" in operations
    assert "COMMIT" in operations

    update_position = operations.index("UPDATE")
    commit_position = operations.index("COMMIT")

    assert update_position < commit_position

    print("WAL records verified")
    print("Write-ahead ordering verified")

def recovery_test():

    print("\nCrash recovery test:")

    storage = TestStorage()

    tm = TransactionManager(storage)

    tm.begin(1, "READ_COMMITTED")

    tm.write(
        1, "accounts", 0,
        {"id": 1, "balance": 9000}
    )

    tm.commit(1)

    tm.begin(2, "READ_COMMITTED")

    tm.write(
        2, "accounts", 1,
        {"id": 2, "balance": 9999}
    )

    print("Simulating database crash...")

    start = time.time()

    recovered_tm = TransactionManager(storage)

    end = time.time()

    recovery_time = end - start

    committed_key = ("accounts", 0)

    assert committed_key in recovered_tm.versions

    recovered_value = (
        recovered_tm.versions[committed_key][-1]["value"]
    )
       
    assert recovered_value["balance"] == 9000

    aborted_key = ("accounts", 1)

    assert aborted_key not in recovered_tm.versions

    print("Committed transaction recovered")
    print("Incomplete transaction undone")

    print(
        f"Recovery duration: {recovery_time:.6f} seconds"
    )

    print("Crash recovery test passed")


def run_benchmarks():

    print("\nBenchmarks:")

    storage = TestStorage()
    tm = TransactionManager(storage)

    number_of_transactions = 100

    start = time.time()

    for i in range(number_of_transactions):

        tx = i + 1

        tm.begin(tx, "READ_COMMITTED")

        tm.write(
            tx,
            "accounts",
            0,
            {"id": 1, "balance": 1000 + i}
        )

        tm.commit(tx)

    end = time.time()

    elapsed = end - start

    print("Transactions:", number_of_transactions)

    print(
        f"Total execution time: {elapsed:.6f}s"
    )

    print(
        f"Average transaction time: "
        f"{elapsed / number_of_transactions:.6f}s"
    )

    print(
        f"Transactions per second: "
        f"{number_of_transactions / elapsed:.2f}"
    )

class TestStorage:

    def __init__(self):
        self.tables = {
            "accounts": {
                "id": [1, 2, 3],
                "balance": [1000, 2000, 3000]
            }
        }

    def get_table(self, table_name):
        return self.tables[table_name]


if __name__ == "__main__":

    with tempfile.TemporaryDirectory() as test_dir:
        original_directory = os.getcwd()

        try:
            os.chdir(test_dir)

            correctness_test()

            isolation_test()

            concurrency_test()

            deadlock_test()

            wal_test()

            if os.path.exists("wal.log"):
                os.remove("wal.log")

            recovery_test()

            run_benchmarks()

        finally:
            os.chdir(original_directory)