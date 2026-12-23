from collections import defaultdict

class LockManager:

    def __init__(self):
        self.locks = {}
        self.wait_graph = defaultdict(set)

    def detect_deadlock(self):

        visited = set()
        path = set()

        def dfs(tx):

            visited.add(tx)
            path.add(tx)

            for neighbor in self.wait_graph[tx]:

                if neighbor not in visited:
                    if dfs(neighbor):
                        return True

                elif neighbor in path:
                    return True

            path.remove(tx)
            return False

        for tx in list(self.wait_graph):
            if tx not in visited:
                if dfs(tx):
                    return True

        return False

    def acquire(self, tx, resource):

        owner = self.locks.get(resource)

        if owner is None or owner == tx:
            self.locks[resource] = tx
            return True

        self.wait_graph[tx].add(owner)

        if self.detect_deadlock():
            self.wait_graph.pop(tx, None)
            raise Exception(
                f"Deadlock detected! Transaction {tx} aborted."
            )

        return False

    def release(self, tx):

        self.locks = {
            resource: owner
            for resource, owner in self.locks.items()
            if owner != tx
        }

        self.wait_graph.pop(tx, None)

        for waiting in self.wait_graph:
            self.wait_graph[waiting].discard(tx)
