"""The same Raft nodes as real processes talking JSON lines over TCP.

    python -m dist.net --group shard0 --id 0 --config cluster.json
"""
import argparse
import json
import os
import queue
import signal
import socket
import socketserver
import threading
import time

from .raft import RaftNode, RaftStorage, LEADER
from .router import Unavailable, COORDINATOR
from .state import ShardStateMachine, CoordinatorStateMachine

TICK_SECONDS = 0.05          # election timeout 0.5-1.0 s, heartbeat 0.15 s


class PeerLink(threading.Thread):
    """Outbound one-way link. Messages are dropped when the peer is down; Raft retransmits."""

    def __init__(self, address):
        super().__init__(daemon=True)
        self.address, self.q, self.sock = tuple(address), queue.Queue(maxsize=256), None
        self.start()

    def put(self, msg):
        try:
            self.q.put_nowait(msg)
        except queue.Full:
            pass

    def run(self):
        while True:
            data = (json.dumps({"raft": self.q.get()}) + "\n").encode()
            try:
                if self.sock is None:
                    self.sock = socket.create_connection(self.address, timeout=0.5)
                self.sock.sendall(data)
            except OSError:
                if self.sock:
                    self.sock.close()
                self.sock = None


class Server:
    def __init__(self, group, node_id, config):
        addresses = config["groups"][group]
        base = os.path.join(config["data_dir"], f"{group}-{node_id}")
        sm = (CoordinatorStateMachine() if group == COORDINATOR else
              ShardStateMachine(os.path.join(base, "engine"), config["dim"], config["metric"]))
        links = {i: PeerLink(a) for i, a in enumerate(addresses) if i != node_id}
        self.changed = threading.Condition(threading.RLock())
        self.node = RaftNode(node_id, range(len(addresses)), RaftStorage(os.path.join(base, "raft")),
                             sm, lambda peer, msg: links[peer].put(msg),
                             snapshot_every=config.get("snapshot_every", 20000))
        self.address = tuple(addresses[node_id])

    def _ticker(self):
        while True:
            time.sleep(TICK_SECONDS)
            with self.changed:
                self.node.tick()
                self.changed.notify_all()

    def handle(self, req):
        with self.changed:
            if "raft" in req:
                self.node.step(req["raft"])
                self.changed.notify_all()
                return None
            n = self.node
            if "status" in req:
                return {"role": n.role, "term": n.term, "commit": n.commit_index, "applied": n.last_applied}
            if n.role != LEADER:
                return {"not_leader": n.leader_id}
            if "write" in req:
                ticket = n.propose(req["write"])
                index, term = ticket
                self.changed.wait_for(lambda: n.last_applied >= index or n.term != term, timeout=2.0)
                if n.results.get(index, (None,))[0] == term:
                    return {"result": n.results[index][1]}
                return {"retry": True}
            ticket = n.start_read()
            if ticket and self.changed.wait_for(lambda: n.read_ready(ticket) or n.term != ticket[0],
                                                timeout=2.0) and n.read_ready(ticket):
                return {"result": n.sm.query(req["read"])}
            return {"retry": True}

    def serve(self):
        server = self

        class Handler(socketserver.StreamRequestHandler):
            def handle(self):
                for line in self.rfile:
                    reply = server.handle(json.loads(line))
                    if reply is not None:
                        self.wfile.write((json.dumps(reply) + "\n").encode())

        socketserver.ThreadingTCPServer.allow_reuse_address = True
        socketserver.ThreadingTCPServer.daemon_threads = True
        with socketserver.ThreadingTCPServer(self.address, Handler) as tcp:
            threading.Thread(target=self._ticker, daemon=True).start()
            tcp.serve_forever()


def request(address, payload, timeout=3.0):
    with socket.create_connection(tuple(address), timeout=timeout) as s:
        s.sendall((json.dumps(payload) + "\n").encode())
        line = s.makefile("rb").readline()
    if not line:
        raise OSError("connection closed")
    return json.loads(line)


class TcpCluster:
    """Client side of the interface Router expects: finds each group's leader and retries."""

    parallel = True

    def __init__(self, config, timeout=5.0):
        self.config, self.timeout = config, timeout
        self.leaders = {g: 0 for g in config["groups"]}

    def _call(self, group, payload):
        addresses = self.config["groups"][group]
        deadline = time.time() + self.timeout
        i = self.leaders[group]
        while time.time() < deadline:
            try:
                reply = request(addresses[i], payload)
            except OSError:
                reply = {"not_leader": None}
            if "result" in reply:
                self.leaders[group] = i
                return reply["result"]
            hint = reply.get("not_leader")
            i = hint if hint is not None and hint != i else (i + 1) % len(addresses)
            time.sleep(0.02)
        raise Unavailable(f"{group}: timed out")

    def write(self, group, cmd):
        return self._call(group, {"write": cmd})

    def read(self, group, query):
        return self._call(group, {"read": query})


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--group", required=True)
    ap.add_argument("--id", type=int, required=True)
    ap.add_argument("--config", required=True)
    a = ap.parse_args()
    signal.signal(signal.SIGTERM, lambda *_: os._exit(0))
    with open(a.config) as f:
        Server(a.group, a.id, json.load(f)).serve()


if __name__ == "__main__":
    main()
