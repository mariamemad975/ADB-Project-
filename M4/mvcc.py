from collections import defaultdict
from M4.lock_manager import LockManager
from M4.wal import WAL
from M4.recovery_manager import RecoveryManager

class TransactionManager:

    def __init__(self, storage):

        self.storage = storage
        self.wal = WAL()
        self.lock_manager = LockManager()

        self.versions = defaultdict(list)

        self.transactions = {}
        self.timestamp = 0

        self.recovery_manager = RecoveryManager(self)
        self.recovery_manager.recover()


    def begin(self, tx, isolation="READ_COMMITTED"):

        levels = [
            "READ_UNCOMMITTED",
            "READ_COMMITTED",
            "REPEATABLE_READ",
            "SERIALIZABLE"
        ]

        if isolation not in levels:
            raise ValueError("Invalid isolation level")

        self.transactions[tx] = {
            "isolation": isolation,
            "snapshot": self.timestamp,
            "writes": [],
            "state": "ACTIVE"
        }

        self.wal.log(
            tx, "BEGIN",
            isolation=isolation
        )

        print("Transaction", tx, "started")


    def read(self, tx, table, row_id):

        t = self.transactions[tx]

        key = (table, row_id)

        if t["isolation"] == "SERIALIZABLE":

            if not self.lock_manager.acquire(tx, key):
                return None

        for write in reversed(t["writes"]):

            if write["key"] == key:
                return write["new"]

        if t["isolation"] == "READ_UNCOMMITTED":

            for other, transaction in self.transactions.items():

                if other == tx:
                    continue

                for write in reversed(transaction["writes"]):

                    if write["key"] == key:
                        return write["new"]

        snapshot = (
            t["snapshot"]
            if t["isolation"] in (
                "REPEATABLE_READ",
                "SERIALIZABLE"
            )
            else self.timestamp
        )

        for version in reversed(self.versions[key]):

            if (
                version["committed"]
                and version["timestamp"] <= snapshot
            ):
                return version["value"]

        data = self.storage.get_table(table)

        if not data:
            return None

        if row_id >= len(next(iter(data.values()))):
            return None

        return {
            col: values[row_id]
            for col, values in data.items()
        }


    def write(self, tx, table, row_id, new_value):

        t = self.transactions[tx]

        key = (table, row_id)

        if not self.lock_manager.acquire(tx, key):
            return False

        old_value = self.read(tx, table, row_id)

        self.wal.log(
            tx,
            "UPDATE",
            table=table,
            row_id=row_id,
            old=old_value,
            new=new_value
        )

        write = {
            "key": key,
            "table": table,
            "row_id": row_id,
            "old": old_value,
            "new": new_value
        }

        t["writes"].append(write)

        self.versions[key].append({
            "tx": tx,
            "value": new_value,
            "timestamp": None,
            "committed": False
        })

        return True

    def commit(self, tx):

        t = self.transactions[tx]

        if t["isolation"] in (
            "REPEATABLE_READ",
            "SERIALIZABLE"
        ):

            for write in t["writes"]:

                key = write["key"]

                for version in reversed(self.versions[key]):

                    if (
                        version["committed"]
                        and version["timestamp"] > t["snapshot"]
                    ):

                        self.abort(tx)

                        raise Exception("Write conflict")

        commit_lsn = self.wal.log(tx, "COMMIT")

        self.timestamp = commit_lsn

        for write in t["writes"]:

            key = write["key"]

            for version in reversed(self.versions[key]):

                if (
                    version["tx"] == tx
                    and not version["committed"]
                ):

                    version["committed"] = True
                    version["timestamp"] = self.timestamp
                    break

        t["state"] = "COMMITTED"

        self.lock_manager.release(tx)

        print("Transaction", tx, "committed")


    def abort(self, tx):

        t = self.transactions[tx]

        for write in reversed(t["writes"]):

            self.wal.log(
                tx,
                "CLR",
                table=write["table"],
                row_id=write["row_id"],
                old=write["new"],
                new=write["old"]
            )

        for key in list(self.versions):

            self.versions[key] = [
                v for v in self.versions[key]
                if v["tx"] != tx
            ]

        t["state"] = "ABORTED"

        self.wal.log(tx, "ABORT")

        self.lock_manager.release(tx)

        print("Transaction", tx, "aborted")