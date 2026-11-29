"""M5 kill-and-relaunch sequences with network delay between the four laptops.

Everything runs on localhost, but any link that would cross laptops goes through
a relay that holds each message for a while. The M4 demo-night bugs only showed
up with real delays, so this is the closest we get without four machines.

Laptops: S1+LFD1, S2+LFD2, S3+LFD3, and RM+GFD+clients. Same-laptop links are instant.
"""

import os
import random
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from collections.abc import Callable
from pathlib import Path

from delayed_network import Delay, DelayedNetwork

ROOT = Path(__file__).resolve().parents[1]
LAPTOP = {
    "S1": "L1", "LFD1": "L1",
    "S2": "L2", "LFD2": "L2",
    "S3": "L3", "LFD3": "L3",
    "RM": "L4", "GFD": "L4", "C1": "L4", "C2": "L4", "C3": "L4",
}  # fmt: skip
LISTENERS = ("RM", "GFD", "LFD1", "LFD2", "LFD3", "S1", "S2", "S3")
REPLICAS = ("S1", "S2", "S3")
CLIENTS = ("C1", "C2", "C3")
PRIMARY = "S2"  # not S1 on purpose: the primary is whatever PRIMARY_ID says

# (from laptop, to laptop) -> how long one message takes
Profile = Callable[[str, str], Delay]


def even(seconds: float) -> Profile:
    """Every cross-laptop link takes the same time."""
    return lambda _src, _dst: lambda: seconds


def slow_laptop(laptop: str, slow: float, fast: float) -> Profile:
    """One laptop is on bad wifi; everyone else hears each other quickly."""
    return lambda src, dst: lambda: slow if laptop in (src, dst) else fast


def seeded(seed: int) -> Profile:
    """Each link gets its own delay (5-150 ms) from the seed, plus per-message jitter."""
    rng = random.Random(seed)
    laptops = sorted(set(LAPTOP.values()))
    base = {(a, b): rng.uniform(0.005, 0.15) for a in laptops for b in laptops if a != b}
    jitter = random.Random(seed + 1)
    return lambda src, dst: lambda: base[src, dst] * jitter.uniform(0.7, 1.3)


class NetworkDelayTests(unittest.TestCase):
    def setUp(self) -> None:
        self.net = DelayedNetwork()
        self.addCleanup(self.net.close)
        self.logdir = Path(tempfile.mkdtemp(prefix="m5-delay-"))
        self.addCleanup(shutil.rmtree, self.logdir, ignore_errors=True)
        self.children: dict[str, subprocess.Popen[bytes]] = {}
        self.addCleanup(self.stop_everything)
        self.profile: Profile = even(0.0)
        self.views: dict[str, dict[str, str]] = {}
        self.ports: dict[str, int] = {}
        self.env = {
            **os.environ,
            "PYTHONPATH": os.pathsep.join([str(ROOT / "src"), str(ROOT / "tests")]),
            "PRIMARY_ID": PRIMARY,
            "CHECKPOINT_FREQ": "20",
            # the LFD relaunches with this; the pid file is how the test finds the new server
            "SERVER_COMMAND": (
                f"{sys.executable} -m distributed_system.server.server --id {{replica_id}}"
                f" >> {self.logdir}/{{replica_id}}.log 2>&1 & echo $! > {self.logdir}/{{replica_id}}.pid"
            ),
        }
        reserved = []
        for name in LISTENERS:
            sock = socket.socket()
            sock.bind(("127.0.0.1", 0))
            reserved.append(sock)
            self.ports[name] = sock.getsockname()[1]
            self.env[f"{name}_HOST"] = "127.0.0.1"
            self.env[f"{name}_PORT"] = str(self.ports[name])
        for sock in reserved:
            sock.close()

    # --- harness -------------------------------------------------------------

    def view(self, laptop: str) -> dict[str, str]:
        """The environment for processes on one laptop: other laptops sit behind relays."""
        if laptop not in self.views:
            env = dict(self.env)
            for target in LISTENERS:
                far = LAPTOP[target]
                if far != laptop:
                    relay = self.net.link(
                        self.ports[target], self.profile(laptop, far), self.profile(far, laptop)
                    )
                    env[f"{target}_PORT"] = str(relay)
            self.views[laptop] = env
        return self.views[laptop]

    def start(self, name: str, module: str, *args: str) -> None:
        with (self.logdir / f"{name}.log").open("ab") as log:
            self.children[name] = subprocess.Popen(
                [sys.executable, "-m", module, *args],
                cwd=ROOT, env=self.view(LAPTOP[name]), stdout=log, stderr=subprocess.STDOUT,
            )  # fmt: skip

    def output(self, name: str) -> str:
        path = self.logdir / f"{name}.log"
        return path.read_text(errors="replace") if path.exists() else ""

    def wait_for(self, name: str, text: str, count: int = 1, timeout: float = 20) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.output(name).count(text) >= count:
                return
            time.sleep(0.03)
        self.fail(f"Missing {text!r} x{count} in {name}\n{self.recent_logs()}")

    def recent_logs(self) -> str:
        """The last few non-heartbeat lines from every process, for failure messages."""
        chunks = []
        for path in sorted(self.logdir.glob("*.log")):
            lines = [line for line in path.read_text(errors="replace").splitlines()
                     if "heartbeat" not in line]  # fmt: skip
            chunks.append(f"--- {path.stem}\n" + "\n".join(lines[-12:]))
        return "\n".join(chunks)

    def server_pid(self, replica: str) -> int:
        """The live pid: the relaunched one if the LFD has restarted it, else our child."""
        pid_file = self.logdir / f"{replica}.pid"
        if pid_file.exists() and pid_file.read_text().strip():
            return int(pid_file.read_text())
        return self.children[replica].pid

    def stop_everything(self) -> None:
        # RM and LFDs first, so nothing gets relaunched while we tear down
        order = [*CLIENTS, "RM", "GFD", "LFD1", "LFD2", "LFD3", *REPLICAS]
        for name in order:
            child = self.children.get(name)
            if child is not None and child.poll() is None:
                child.kill()
                child.wait(timeout=3)
        for pid_file in self.logdir.glob("*.pid"):
            try:
                os.kill(int(pid_file.read_text()), signal.SIGKILL)
            except (ProcessLookupError, ValueError):
                pass

    # --- scenario ------------------------------------------------------------

    def start_system(self, mode: str) -> None:
        self.env["REPLICATION_MODE"] = mode
        self.start("RM", "distributed_system.rm.rm")
        self.wait_for("RM", "RM listening")
        self.start("GFD", "distributed_system.gfd.gfd", "--heartbeat-freq", "10", "--timeout", "1")
        self.wait_for("RM", "GFD registered")
        for index in (1, 2, 3):
            self.start(f"LFD{index}", "headless_lfd", "--id", f"LFD{index}",
                       "--heartbeat-freq", "10", "--timeout", "0.5")  # fmt: skip
            self.wait_for("GFD", f"LFD{index} registered with GFD")
        for replica in (PRIMARY, *(name for name in REPLICAS if name != PRIMARY)):
            self.start(replica, "distributed_system.server.server", "--id", replica)
            self.wait_for(replica, "RM confirmed readiness")
        for client in CLIENTS:
            self.start(client, "distributed_system.client", "--id", client,
                       "--interval", "0.1", "--count", "100000")  # fmt: skip
        for client in CLIENTS:
            self.wait_for(client, "Received <", count=3)

    def kill_and_expect_relaunch(self, mode: str, replica: str) -> None:
        """Kill one replica, then wait for the RM to bring it back with no help from us."""
        asked = self.output("RM").count(f"RM: relaunching {replica} (attempt 1/")
        ready = self.output(replica).count("RM confirmed readiness")
        os.kill(self.server_pid(replica), signal.SIGKILL)
        self.wait_for("RM", f"RM: relaunching {replica} (attempt 1/", count=asked + 1)
        self.wait_for(replica, "RM confirmed readiness", count=ready + 1)
        # the relaunched replica is doing its job again: serving requests, or
        # (as a passive backup) taking checkpoints from the primary
        working = "applied checkpoint" if mode == "passive" else "after processing"
        self.wait_for(replica, working, count=self.output(replica).count(working) + 3)
        replies = {client: self.output(client).count("Received <") for client in CLIENTS}
        for client in CLIENTS:  # and clients are still getting answers
            self.wait_for(client, "Received <", count=replies[client] + 3)

    def current_primary(self) -> str:
        return re.findall(r"GFD: primary is (S[123])", self.output("GFD"))[-1]

    def final_state(self, replica: str) -> int | None:
        """The last my_state a replica printed, from a request or from a checkpoint."""
        states = re.findall(
            r"my_state = (\d+) after processing|my_state = \d+ -> (\d+)", self.output(replica)
        )
        return int(states[-1][0] or states[-1][1]) if states else None

    def finish_and_check(self, mode: str, faults: int) -> None:
        for client in CLIENTS:
            self.children[client].send_signal(signal.SIGINT)
        answered = 0
        for client in CLIENTS:
            self.assertEqual(self.children[client].wait(timeout=10), 0, self.output(client)[-800:])
            numbers = sorted({int(number) for number in re.findall(
                rf"Received <{client}, S[123], (\d+), reply", self.output(client))})  # fmt: skip
            # no request was skipped or lost across the faults
            self.assertEqual(numbers, list(range(1, len(numbers) + 1)), client)
            answered += len(numbers)

        # every replica settles on the same state. A request that was in flight when
        # a client stopped may or may not count, so allow one extra per client.
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            states = {replica: self.final_state(replica) for replica in REPLICAS}
            if len(set(states.values())) == 1 and (states["S1"] or 0) >= answered:
                break
            time.sleep(0.1)
        self.assertEqual(len(set(states.values())), 1, f"replicas disagree: {states}")
        self.assertIn(states["S1"], range(answered, answered + len(CLIENTS) + 1), states)

        logs = {name: self.output(name) for name in (*LISTENERS, *CLIENTS)}
        for name, text in logs.items():
            self.assertNotIn("Traceback", text, f"{name} crashed:\n{text[-1500:]}")
        # only the replicas we killed were ever relaunched
        self.assertEqual(logs["RM"].count("RM: relaunching"), faults, self.recent_logs())
        self.assertNotIn("relaunch_failed", logs["GFD"])
        if mode == "passive":
            promotions = sum(logs[replica].count("promoted to primary") for replica in REPLICAS)
            self.assertEqual(promotions, 1, self.recent_logs())

    def run_active(self, profile: Profile) -> None:
        """A4-A7: kill a replica, kill it again, then kill a different one."""
        self.profile = profile
        self.start_system("active")
        for replica in ("S1", "S1", "S3"):
            self.kill_and_expect_relaunch("active", replica)
        self.finish_and_check("active", faults=3)

    def run_passive(self, profile: Profile) -> None:
        """P4-P7: kill the primary, kill it again as a backup, then kill the other backup."""
        self.profile = profile
        self.start_system("passive")
        self.wait_for("GFD", f"GFD: primary is {PRIMARY}")
        self.kill_and_expect_relaunch("passive", PRIMARY)
        elected = self.current_primary()
        self.assertNotEqual(elected, PRIMARY)
        self.kill_and_expect_relaunch("passive", PRIMARY)
        (other_backup,) = set(REPLICAS) - {PRIMARY, elected}
        self.kill_and_expect_relaunch("passive", other_backup)
        self.assertEqual(self.current_primary(), elected)
        self.finish_and_check("passive", faults=3)

    # --- tests ---------------------------------------------------------------

    def test_active_with_even_delay(self) -> None:
        self.run_active(even(0.05))

    def test_passive_when_the_rm_laptop_is_slow(self) -> None:
        # replicas hear from each other long before they hear from the RM
        self.run_passive(slow_laptop("L4", slow=0.15, fast=0.01))

    def test_active_with_random_delays(self) -> None:
        self.run_active(seeded(749))

    def test_passive_with_random_delays(self) -> None:
        # with the PR #40 fix undone this fails every run: the relaunched replica never leaves recovery
        self.run_passive(seeded(18))


if __name__ == "__main__":
    unittest.main()
