import numpy as np
from M3.query_interface import Query

class QueryEngine:
    def __init__(self, storage):
        self.storage = storage

    def select(self, table_name, filters):
        data = self.storage.get_table(table_name)

        mask = np.ones(len(next(iter(data.values()))), dtype=bool)
        
        for col, val in filters:
            mask &= (data[col] == val)
            
        return {k: v[mask] for k, v in data.items()}

    def project(self, data, columns):
        return {k: data[k] for k in columns if k in data}

    def hash_join(self, left, right, l_on, r_on):
        l_keys = left[l_on]
        r_keys = right[r_on]
        
        hash_map = {}
        for idx, val in enumerate(r_keys):
            hash_map.setdefault(val, []).append(idx)
            
        results = []
        for idx, val in enumerate(l_keys):
            if val in hash_map:
                for r_idx in hash_map[val]:
                    results.append((idx, r_idx))
        return results

    def nested_loop_join(self, left, right, l_on, r_on):
        l_keys = left[l_on]
        r_keys = right[r_on]
        results = []
        for i, v1 in enumerate(l_keys):
            for j, v2 in enumerate(r_keys):
                if v1 == v2:
                    results.append((i, j))
        return results

    def optimize_and_execute(self, query: Query):
        t1_data = self.select(query.table_name, query.filters)
        
        if query.projections:
            t1_data = self.project(t1_data, query.projections)

        if not query.join_info:
            return t1_data

        t2_name, l_on, r_on = query.join_info
        t2_data = self.storage.get_table(t2_name)
        
        n = len(next(iter(t1_data.values())))
        m = len(next(iter(t2_data.values())))
        
        cost_nl = n * m
        cost_hash = n + m
        
        plan = "Hash Join" if cost_hash < cost_nl else "Nested Loop Join"
        cost = min(cost_nl, cost_hash)
        
        self.visualize(query.table_name, t2_name, plan, cost)
        
        if plan == "Hash Join":
            return self.hash_join(t1_data, t2_data, l_on, r_on)
        return self.nested_loop_join(t1_data, t2_data, l_on, r_on)

    def visualize(self, t1, t2, op, cost):
        print(f"\n EXECUTION PLAN: \nScan({t1}) + \nScan({t2}) ───> {op}\nEst. Cost: {cost}\n")