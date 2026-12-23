# Advanced Database Project (M6 integration)

| Part | Folder |
|---|---|
| M1/M2 storage, indexes, object store | `Pdb/` |
| M3 query engine  | `M3/` |
| M4 transactions and recovery  | `M4/` |
| M5 sharding, Raft, two-phase commit, vector search | `dist/` |
| M6 integration | `system.py` |

Needs Python 3.10+, NumPy and matplotlib (charts only). Linux or macOS.

    python demo/m6_demo.py           # all components
    python benchmarks/bench_m6.py    # timings, writes results/m6_*.csv
    python -m pytest tests           # existing M2 and M5 tests
