"""Starts a real cluster (one process per replica) on localhost, for the demo and benchmarks."""
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time

from .net import TcpCluster, request

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))


def _free_ports(n):
    socks = [socket.socket() for _ in range(n)]
    for s in socks:
        s.bind(("127.0.0.1", 0))
    ports = [s.getsockname()[1] for s in socks]
    for s in socks:
        s.close()
    return ports


class LocalCluster:
    def __init__(self, shards=3, replicas=3, dim=8, metric="cosine"):
        self.work = tempfile.mkdtemp(prefix="m5_cluster_")
        self.replicas = replicas
        self.groups = [f"shard{i}" for i in range(shards)] + ["tm"]
        ports = iter(_free_ports(len(self.groups) * replicas))
        self.config = {"data_dir": self.work, "dim": dim, "metric": metric,
                       "groups": {g: [["127.0.0.1", next(ports)] for _ in range(replicas)] for g in self.groups}}
        self.config_path = os.path.join(self.work, "cluster.json")
        with open(self.config_path, "w") as f:
            json.dump(self.config, f)
        self.procs = {}

    def __enter__(self):
        try:
            for g in self.groups:
                for i in range(self.replicas):
                    self.start(g, i)
            for g in self.groups:
                self.leader(g)
        except BaseException:
            self.__exit__()
            raise
        self.client = TcpCluster(self.config, timeout=10.0)
        return self

    def __exit__(self, *exc):
        for p in self.procs.values():
            p.kill()
            p.wait()
        shutil.rmtree(self.work, ignore_errors=True)

    def start(self, group, i):
        self.procs[(group, i)] = subprocess.Popen(
            [sys.executable, "-m", "dist.net", "--group", group, "--id", str(i),
             "--config", self.config_path], cwd=ROOT)

    def kill(self, group, i):
        self.procs[(group, i)].kill()          # SIGKILL: no chance to flush anything
        self.procs[(group, i)].wait()

    def dead(self):
        return [k for k, p in self.procs.items() if p.poll() is not None]

    def leader(self, group, timeout=15.0):
        end = time.time() + timeout
        while time.time() < end:
            for i in range(self.replicas):
                try:
                    if request(self.config["groups"][group][i], {"status": 1})["role"] == "leader":
                        return i
                except OSError:
                    pass
            time.sleep(0.02)
        raise RuntimeError(f"no leader in {group}")
