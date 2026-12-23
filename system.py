"""M6: connects M2 storage (Pdb) to the M3 query engine and the M4 transaction manager."""

import os
import numpy as np

import M4.mvcc
from M3.query_engine import QueryEngine
from M4.wal import WAL
from Pdb import Database


def _columns(db, name):
    """A Pdb table as {column: [values]}. M4 row_id is the position in these lists."""
    t = db.table(name)
    rows = [row for _, row in t.store.scan_columns(None)]
    return {c: [r[i] for r in rows] for i, c in enumerate(t.schema.names())}


class BaseStorage:
    """Stored data only. M4 reads this and keeps newer versions itself."""

    def __init__(self, db):
        self.db = db

    def get_table(self, name):
        return _columns(self.db, name)


class CommittedView(BaseStorage):
    """Stored data plus the latest committed M4 versions, as NumPy arrays for M3."""

    def __init__(self, db, tm):
        super().__init__(db)
        self.tm = tm

    def get_table(self, name):
        data = _columns(self.db, name)
        for (table, row), versions in self.tm.versions.items():
            done = [v for v in versions if v["committed"]]
            if table == name and done:
                for col, value in max(done, key=lambda v: v["timestamp"])["value"].items():
                    data[col][row] = value
        return {c: np.array(v) for c, v in data.items()}


class System:
    def __init__(self, path):
        self.db = Database(os.path.join(path, "db"))
        wal = os.path.abspath(os.path.join(path, "wal.log"))
        M4.mvcc.WAL = lambda: WAL(wal)   # keep the log beside the data, not in the current folder
        self.tm = M4.mvcc.TransactionManager(BaseStorage(self.db))
        self.queries = QueryEngine(CommittedView(self.db, self.tm))

    def close(self):
        self.db.close()
