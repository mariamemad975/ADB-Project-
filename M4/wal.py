import json
import os

class WAL:

    def __init__(self, filename="wal.log"):
        self.filename = filename
        self.lsn = 0

        if os.path.exists(filename):
            with open(filename, "r") as f:
                for line in f:
                    if line.strip():
                        self.lsn = max(
                            self.lsn,
                            json.loads(line)["lsn"]
                        )

    def log(self, tx, operation, **data):

        self.lsn += 1

        record = {
            "lsn": self.lsn,
            "tx": tx,
            "op": operation,
            **data
        }

        with open(self.filename, "a") as f:
            f.write(json.dumps(record) + "\n")
            f.flush()
            os.fsync(f.fileno())

        return self.lsn

    def read(self):

        if not os.path.exists(self.filename):
            return []

        with open(self.filename, "r") as f:
            return [
                json.loads(line)
                for line in f if line.strip()
            ]