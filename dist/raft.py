"""Raft consensus (Ongaro & Ousterhout): election, log replication, persistence, snapshots, read index.

A RaftNode does no networking and starts no threads. The caller drives it with tick() (time)
and step(msg) (incoming message), and it sends through the `send(peer, msg)` callback. The same
code therefore runs on the simulated network (dist/sim.py) and over TCP (dist/net.py).
"""
import json
import os
import random

FOLLOWER, CANDIDATE, LEADER = "follower", "candidate", "leader"


def _sync_dir(path):
    fd = os.open(os.path.dirname(path), os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _atomic_write(path, obj, fsync):
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        f.write(json.dumps(obj))       # dumps uses the C encoder; matters for large snapshots
        f.flush()
        if fsync:
            os.fsync(f.fileno())
    os.replace(tmp, path)
    if fsync:
        _sync_dir(path)


class RaftStorage:
    """Durable term/vote (meta.json), snapshot (snapshot.json) and log (log.jsonl)."""

    def __init__(self, path, fsync=True):
        os.makedirs(path, exist_ok=True)
        self.meta_path = os.path.join(path, "meta.json")
        self.snap_path = os.path.join(path, "snapshot.json")
        self.log_path = os.path.join(path, "log.jsonl")
        self.fsync = fsync

    def load(self):
        meta = {"term": 0, "voted_for": None}
        snap = {"index": 0, "term": 0, "state": None}
        if os.path.exists(self.meta_path):
            with open(self.meta_path) as f:
                meta = json.load(f)
        if os.path.exists(self.snap_path):
            with open(self.snap_path) as f:
                snap = json.load(f)
        log, damaged = [], False
        if os.path.exists(self.log_path):
            with open(self.log_path) as f:
                for line in f:
                    try:
                        if not line.endswith("\n"):
                            raise ValueError("torn record")
                        index, term, cmd = json.loads(line)
                    except ValueError:
                        damaged = True      # a torn last record was never acknowledged
                        break
                    if index <= snap["index"]:
                        continue            # crash between writing a snapshot and trimming the log
                    log.append((term, cmd))
        if damaged:
            self.rewrite(snap["index"], log)
        return meta, snap, log

    def save_meta(self, term, voted_for):
        _atomic_write(self.meta_path, {"term": term, "voted_for": voted_for}, self.fsync)

    def append(self, first_index, entries):
        with open(self.log_path, "a") as f:
            for i, (term, cmd) in enumerate(entries):
                f.write(json.dumps([first_index + i, term, cmd]) + "\n")
            f.flush()
            if self.fsync:
                os.fsync(f.fileno())

    def rewrite(self, snap_index, log):
        tmp = self.log_path + ".tmp"
        with open(tmp, "w") as f:
            for i, (term, cmd) in enumerate(log):
                f.write(json.dumps([snap_index + 1 + i, term, cmd]) + "\n")
            f.flush()
            if self.fsync:
                os.fsync(f.fileno())
        os.replace(tmp, self.log_path)
        if self.fsync:
            _sync_dir(self.log_path)

    def save_snapshot(self, index, term, state):
        _atomic_write(self.snap_path, {"index": index, "term": term, "state": state}, self.fsync)


class RaftNode:
    ELECTION_TICKS = (10, 20)
    HEARTBEAT_TICKS = 3
    MAX_BATCH = 64

    def __init__(self, node_id, peers, storage, state_machine, send, rng=None, snapshot_every=1000):
        self.id = node_id
        self.peers = [p for p in peers if p != node_id]
        self.quorum = (len(self.peers) + 1) // 2 + 1
        self.storage, self.sm, self.send = storage, state_machine, send
        self.rng = rng or random.Random()
        self.snapshot_every = snapshot_every

        meta, snap, log = storage.load()
        self.term, self.voted_for = meta["term"], meta["voted_for"]
        self.snap_index, self.snap_term, self.log = snap["index"], snap["term"], log
        self.snap_state = snap["state"]
        if self.snap_state is not None:
            self.sm.restore(self.snap_state)

        self.role, self.leader_id = FOLLOWER, None
        self.commit_index = self.last_applied = self.snap_index
        self.results = {}           # index -> (term, result) of recently applied entries
        self.next_index, self.match_index = {}, {}
        self.inflight = {}          # peer -> an append is on its way and not yet answered
        self.votes = set()
        self.read_seq = 0
        self.read_acks = {}         # peer -> highest heartbeat sequence it has answered
        self._reset_election_timer()
        self.heartbeat_left = 0

    # ---- log helpers (indexes are 1-based; entries up to snap_index live in the snapshot)
    @property
    def last_index(self):
        return self.snap_index + len(self.log)

    def term_at(self, index):
        if index == self.snap_index:
            return self.snap_term
        if self.snap_index < index <= self.last_index:
            return self.log[index - self.snap_index - 1][0]
        return None

    def _reset_election_timer(self):
        self.election_left = self.rng.randint(*self.ELECTION_TICKS)

    # ---- time
    def tick(self):
        if self.role == LEADER:
            self.heartbeat_left -= 1
            if self.heartbeat_left <= 0:
                self.broadcast()
        else:
            self.election_left -= 1
            if self.election_left <= 0:
                self._start_election()

    # ---- elections
    def _become_follower(self, term, leader=None):
        if term > self.term:
            self.term, self.voted_for = term, None
            self.storage.save_meta(self.term, self.voted_for)
        self.role, self.leader_id = FOLLOWER, leader

    def _start_election(self):
        self.role, self.leader_id = CANDIDATE, None
        self.term += 1
        self.voted_for = self.id
        self.storage.save_meta(self.term, self.voted_for)
        self.votes = {self.id}
        self._reset_election_timer()
        if len(self.votes) >= self.quorum:
            return self._become_leader()
        for p in self.peers:
            self.send(p, {"type": "vote_req", "term": self.term, "from": self.id,
                          "last_index": self.last_index, "last_term": self.term_at(self.last_index)})

    def _become_leader(self):
        self.role, self.leader_id = LEADER, self.id
        self.next_index = {p: self.last_index + 1 for p in self.peers}
        self.match_index = {p: 0 for p in self.peers}
        self.read_acks = {p: 0 for p in self.peers}
        self.inflight = {p: False for p in self.peers}
        # A no-op in the new term lets entries from earlier terms become committed safely.
        self.propose({"op": "noop"})

    # ---- client side
    def propose(self, cmd):
        """Leader only. Returns (index, term), or None if this node is not the leader."""
        if self.role != LEADER:
            return None
        self.log.append((self.term, cmd))
        index = self.last_index
        self.storage.append(index, [(self.term, cmd)])
        term = self.term
        # One append in flight per follower: entries proposed meanwhile leave together in the next
        # batch. A lost message is retransmitted by the heartbeat.
        for p in self.peers:
            if not self.inflight[p]:
                self._send_append(p)
        self._advance_commit()
        return index, term

    def start_read(self):
        """Linearizable read, step 1. Returns a ticket, or None (not leader / not ready yet)."""
        if self.role != LEADER or self.term_at(self.commit_index) != self.term:
            return None
        self.read_seq += 1
        ticket = (self.term, self.read_seq, self.commit_index)
        self.broadcast()
        return ticket

    def read_ready(self, ticket):
        """True once a majority has confirmed we were still leader after the ticket was taken."""
        term, seq, index = ticket
        if self.role != LEADER or self.term != term:
            return False
        acks = 1 + sum(1 for p in self.peers if self.read_acks.get(p, 0) >= seq)
        return acks >= self.quorum and self.last_applied >= index

    # ---- replication
    def broadcast(self):
        self.heartbeat_left = self.HEARTBEAT_TICKS
        for p in self.peers:
            self._send_append(p)

    def _send_append(self, peer):
        nxt = self.next_index[peer]
        self.inflight[peer] = True
        if nxt <= self.snap_index:
            self.send(peer, {"type": "snapshot", "term": self.term, "from": self.id, "seq": self.read_seq,
                             "index": self.snap_index, "last_term": self.snap_term,
                             "state": self.snap_state})
            return
        start = nxt - self.snap_index - 1
        self.send(peer, {"type": "append", "term": self.term, "from": self.id, "seq": self.read_seq,
                         "prev_index": nxt - 1, "prev_term": self.term_at(nxt - 1),
                         "entries": self.log[start:start + self.MAX_BATCH], "commit": self.commit_index})

    def _advance_commit(self):
        for n in range(self.last_index, self.commit_index, -1):
            if self.term_at(n) != self.term:
                break               # only current-term entries are committed by counting replicas
            if 1 + sum(1 for p in self.peers if self.match_index[p] >= n) >= self.quorum:
                self.commit_index = n
                self._apply()
                break

    def _apply(self):
        while self.last_applied < self.commit_index:
            i = self.last_applied + 1
            term, cmd = self.log[i - self.snap_index - 1]
            result = None if cmd.get("op") == "noop" else self.sm.apply(cmd)
            self.last_applied = i
            self.results[i] = (term, result)
            self.results.pop(i - 2000, None)
        if self.snapshot_every and self.last_applied - self.snap_index >= self.snapshot_every:
            self.take_snapshot()

    def take_snapshot(self):
        index, term = self.last_applied, self.term_at(self.last_applied)
        if index <= self.snap_index:
            return
        state = self.sm.snapshot()
        self.storage.save_snapshot(index, term, state)
        self.log = self.log[index - self.snap_index:]
        self.snap_index, self.snap_term, self.snap_state = index, term, state
        self.storage.rewrite(index, self.log)

    # ---- incoming messages
    def step(self, m):
        if m["term"] > self.term:
            self._become_follower(m["term"])
        getattr(self, "_on_" + m["type"])(m)

    def _on_vote_req(self, m):
        up_to_date = (m["last_term"], m["last_index"]) >= (self.term_at(self.last_index), self.last_index)
        grant = m["term"] == self.term and self.voted_for in (None, m["from"]) and up_to_date
        if grant:
            self.voted_for = m["from"]
            self.storage.save_meta(self.term, self.voted_for)
            self._reset_election_timer()
        self.send(m["from"], {"type": "vote_resp", "term": self.term, "from": self.id, "granted": grant})

    def _on_vote_resp(self, m):
        if self.role == CANDIDATE and m["term"] == self.term and m["granted"]:
            self.votes.add(m["from"])
            if len(self.votes) >= self.quorum:
                self._become_leader()

    def _reply(self, m, success, match):
        self.send(m["from"], {"type": "append_resp", "term": self.term, "from": self.id,
                              "success": success, "match": match, "seq": m["seq"]})

    def _on_append(self, m):
        if m["term"] < self.term:
            return self._reply(m, False, 0)
        self._become_follower(m["term"], m["from"])
        self._reset_election_timer()
        prev, entries = m["prev_index"], m["entries"]
        if prev < self.snap_index:          # already covered by our snapshot
            entries = entries[self.snap_index - prev:]
            prev = self.snap_index
        elif self.term_at(prev) != m["prev_term"]:
            return self._reply(m, False, min(prev - 1, self.last_index))   # hint for backing up
        new_from = None
        for k, (term, _cmd) in enumerate(entries):
            if self.term_at(prev + 1 + k) != term:
                new_from = k
                break
        if new_from is not None:
            first = prev + 1 + new_from
            fresh = [(t, c) for t, c in entries[new_from:]]
            conflict = first <= self.last_index
            self.log = self.log[:first - self.snap_index - 1] + fresh
            if conflict:
                self.storage.rewrite(self.snap_index, self.log)
            else:
                self.storage.append(first, fresh)
        match = prev + len(entries)
        if m["commit"] > self.commit_index:
            self.commit_index = max(self.commit_index, min(m["commit"], match))
            self._apply()
        self._reply(m, True, match)

    def _on_append_resp(self, m):
        if self.role != LEADER or m["term"] != self.term:
            return
        p = m["from"]
        self.inflight[p] = False
        self.read_acks[p] = max(self.read_acks[p], m["seq"])
        if m["success"]:
            self.match_index[p] = max(self.match_index[p], m["match"])
            self.next_index[p] = self.match_index[p] + 1
            self._advance_commit()
            if self.next_index[p] <= self.last_index:
                self._send_append(p)
        else:
            self.next_index[p] = max(self.match_index[p] + 1, min(self.next_index[p] - 1, m["match"] + 1))
            self._send_append(p)

    def _on_snapshot(self, m):
        if m["term"] < self.term:
            return self._reply(m, False, 0)
        self._become_follower(m["term"], m["from"])
        self._reset_election_timer()
        index = m["index"]
        if index > self.commit_index:
            keep = self.log[index - self.snap_index:] if self.term_at(index) == m["last_term"] else []
            self.storage.save_snapshot(index, m["last_term"], m["state"])
            self.sm.restore(m["state"])
            self.log, self.snap_index, self.snap_term = keep, index, m["last_term"]
            self.snap_state = m["state"]
            self.commit_index = self.last_applied = index
            self.storage.rewrite(index, self.log)
        self._reply(m, True, index)
