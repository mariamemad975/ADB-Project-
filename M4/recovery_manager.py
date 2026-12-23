class RecoveryManager:

    def __init__(self, transaction_manager):

        self.tm = transaction_manager
        self.wal = transaction_manager.wal

    def recover(self):

        logs = self.wal.read()

        if not logs:
            #print("No recovery needed")
            return

        #print("\nRECOVERY")

        #print("\n1. ANALYSIS")

        committed = {}
        aborted = set()

        for record in logs:

            tx = record["tx"]

            if record["op"] == "COMMIT":
                committed[tx] = record["lsn"]

            elif record["op"] == "ABORT":
                aborted.add(tx)

        winners = set(committed) - aborted

        #print("Committed transactions:", winners)

        #print("\n2. REDO")

        self.tm.versions.clear()

        for record in logs:

            if record["op"] != "UPDATE":
                continue

            tx = record["tx"]

            if tx not in winners:
                continue

            key = (record["table"], record["row_id"])

            self.tm.versions[key].append({
                "tx": tx,
                "value": record["new"],
                "timestamp": committed[tx],
                "committed": True
            })

            self.tm.timestamp = max(
                self.tm.timestamp,
                committed[tx]
            )

            #print("Redo:", key)

        #print("\n3. UNDO")

        losers = {
            record["tx"]
            for record in logs
            if record["op"] == "BEGIN"
        } - winners - aborted

        for tx in losers:

            #print("Undo incomplete transaction:", tx)

            self.wal.log(tx, "ABORT")

        #print("\nRecovery completed successfully.")