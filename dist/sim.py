"""A whole cluster in one process with a seeded, fault-injecting network. Used by tests and benchmarks.

Time is a tick counter, so a failing run can be replayed exactly from its seed.
Faults: crash/restart a node, isolate nodes, drop, delay and reorder messages.
"""
import json
import os
import random

from .raft import RaftNode, RaftStorage, LEADER
from .router import Router, Unavailable, COORDINATOR
from .state import ShardStateMachine, CoordinatorStateMachine


class SimCluster:
    def __init__(self, path, shards=3, replicas=3, dim=8, metric="cosine", seed=0,
                 drop=0.0, max_delay=1, snapshot_every=1000, fsync=False, timeout_ticks=600):
        self.path, self.dim, self.metric = path, dim, metric
        self.num_shards, self.replicas = shards, replicas
        self.rng = random.Random(seed)
        self.drop, self.max_delay = drop, max_delay
        self.snapshot_every, self.fsync, self.timeout_ticks = snapshot_every, fsync, timeout_ticks
        self.groups = [f"shard{i}" for i in range(shards)] + [COORDINATOR]
        self.nodes = {}           # (group, i) -> RaftNode; missing = crashed
        self.isolated = set()     # nodes cut off from all others
        self.queue = []           # (deliver_at, order, destination, message)
        self.now = self.order = self.messages = 0
        for g in self.groups:
            for i in range(replicas):
                self.start(g, i)
        for g in self.groups:
            self.leader(g)

    def router(self, **kw):
        return Router(self, self.num_shards, **kw)

    # ---- nodes
    def start(self, group, i):
        base = os.path.join(self.path, f"{group}-{i}")
        sm = (CoordinatorStateMachine() if group == COORDINATOR
              else ShardStateMachine(os.path.join(base, "engine"), self.dim, self.metric))

        def send(peer, msg, group=group, src=i):
            self.messages += 1
            if (group, src) in self.isolated or (group, peer) in self.isolated or self.rng.random() < self.drop:
                return
            self.order += 1
            at = self.now + self.rng.randint(1, self.max_delay)
            self.queue.append((at, self.order, (group, peer), json.dumps(msg)))   # copy, as a wire would

        self.nodes[(group, i)] = RaftNode(
            i, range(self.replicas), RaftStorage(os.path.join(base, "raft"), self.fsync), sm, send,
            rng=random.Random(self.rng.random()), snapshot_every=self.snapshot_every)

    def crash(self, group, i):
        """Lose all memory; only what Raft wrote to disk survives."""
        node = self.nodes.pop((group, i), None)
        if node:
            node.sm.close()

    def close(self):
        for key in list(self.nodes):
            self.crash(*key)

    # ---- time
    def tick(self, n=1):
        for _ in range(n):
            self.now += 1
            due = sorted(m for m in self.queue if m[0] <= self.now)
            self.queue = [m for m in self.queue if m[0] > self.now]
            for _, _, dst, data in due:
                if dst in self.nodes and dst not in self.isolated:
                    self.nodes[dst].step(json.loads(data))
            for key in list(self.nodes):
                self.nodes[key].tick()

    def current_leader(self, group):
        found = [n for (g, i), n in self.nodes.items()
                 if g == group and n.role == LEADER and (g, i) not in self.isolated]
        return max(found, key=lambda n: n.term, default=None)

    def leader(self, group):
        for _ in range(self.timeout_ticks):
            n = self.current_leader(group)
            if n:
                return n
            self.tick()
        raise Unavailable(f"{group}: no leader")

    # ---- the interface the router uses
    def write(self, group, cmd):
        """Propose and wait. Retries after a leader change; every command is safe to repeat
        except that a repeated insert reports "exists"."""
        deadline = self.now + self.timeout_ticks
        ticket = node = None
        while self.now < deadline:
            if ticket is None:
                node = self.current_leader(group)
                ticket = node.propose(cmd) if node else None
            if ticket:
                index, term = ticket
                if node.results.get(index, (None,))[0] == term:
                    return node.results[index][1]
                alive = node in self.nodes.values()
                if not alive or node.term != term or node is not self.current_leader(group):
                    ticket = None
                    self.tick()
                    continue
            self.tick()
        raise Unavailable(f"{group}: write timed out")

    def read(self, group, query):
        deadline = self.now + self.timeout_ticks
        ticket = node = None
        while self.now < deadline:
            if ticket is None:
                node = self.current_leader(group)
                ticket = node.start_read() if node else None
            if ticket:
                if node.read_ready(ticket):
                    return node.sm.query(query)
                if node not in self.nodes.values() or node is not self.current_leader(group):
                    ticket = None
            self.tick()
        raise Unavailable(f"{group}: read timed out")
