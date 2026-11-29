"""Track liveness and coordinate replica recovery.

Run with ``uv run rm``. See README for the proposed GFD message format.
"""

from __future__ import annotations

import argparse
import selectors
import socket
import time
from dataclasses import dataclass
from uuid import uuid4

from distributed_system.common import BufferedJsonConnection, log, set_process_id
from distributed_system.config import (
    MAX_RELAUNCH_ATTEMPTS, PRIMARY_ID, RELAUNCH_DELAY, RELAUNCH_TIMEOUT,
    REPLICATION_MODE, SERVERS, resolve_address,
)

STATUS_PRINT_INTERVAL = 5.0  # seconds between RM status lines, so the demo shows the whole picture


@dataclass
class Relaunch:
    """Restart attempts for one absence, independent of checkpoint recovery."""

    deadline: float
    attempt: int = 0
    failed: bool = False


@dataclass
class Recovery:
    """One replica control connection and its current recovery attempt."""

    sock: socket.socket
    recovery_id: str | None = None
    donor: str | None = None
    ready: bool = False
    waiting_logged: bool = False


class ReplicationManager:
    def __init__(self, host_override: str | None = None, port_override: int | None = None):
        """Initialize membership and recovery state for this RM run."""
        self.host, self.port = resolve_address("RM", host_override, port_override)
        self.membership: list[str] = []
        self.replicas: dict[str, Recovery] = {}
        self._relaunches: dict[str, Relaunch] = {}
        self.primary_id: str | None = PRIMARY_ID
        self._snapshot_received = False
        self._bootstrapped = False
        self._next_status = 0.0
        self._last_topology = None
        self._gfd: socket.socket | None = None
        self._connections: dict[socket.socket, BufferedJsonConnection] = {}
        self._selector = selectors.DefaultSelector()

    @property
    def member_count(self) -> int:
        """Count replicas reported alive by GFD, including recovering ones."""
        return len(self.membership)

    def _print_membership(self) -> None:
        """Print the latest GFD membership in the required console format."""
        suffix = f": {', '.join(self.membership)}" if self.membership else ""
        word = "member" if self.member_count == 1 else "members"
        log(f"RM: {self.member_count} {word}{suffix}", kind="membership")

    @staticmethod
    def _replica(value: object) -> str:
        """Validate a replica identifier against configured addresses."""
        if not isinstance(value, str) or value not in SERVERS:
            raise ValueError("Expected a configured replica_id")
        return value

    def _send(self, sock: socket.socket, message: dict) -> None:
        """Queue a control message without blocking the event loop."""
        self._connections[sock].queue(message)
        self._selector.modify(sock, selectors.EVENT_READ | selectors.EVENT_WRITE)

    def _tick_relaunches(self) -> None:
        """Dispatch due attempts only with a current GFD membership view."""
        if self._gfd is None or not self._snapshot_received:
            return
        now = time.monotonic()
        for replica, state in list(self._relaunches.items()):
            if replica in self.membership:
                del self._relaunches[replica]
                continue
            if now < state.deadline:
                continue
            if state.attempt >= MAX_RELAUNCH_ATTEMPTS:
                log(f"RM: giving up relaunching {replica} after {state.attempt} attempts",
                    kind="failure")
                del self._relaunches[replica]
                continue
            state.attempt += 1
            state.failed = False
            state.deadline = now + RELAUNCH_TIMEOUT
            self._send(self._gfd, {"type": "relaunch_replica",
                                   "replica_id": replica, "attempt": state.attempt})
            log(f"RM: relaunching {replica} (attempt {state.attempt}/{MAX_RELAUNCH_ATTEMPTS})",
                kind="state")

    def _wait_timeout(self) -> float:
        """Wake for status or a restart deadline without blocking other traffic."""
        deadlines = [self._next_status]
        if self._gfd is not None and self._snapshot_received:
            deadlines.extend(state.deadline for state in self._relaunches.values())
        return max(0.0, min(deadlines) - time.monotonic())

    def _handle_relaunch_failed(self, message: dict) -> None:
        """Record a failed launch without advancing the retry deadline or count."""
        replica = self._replica(message.get("replica_id"))
        reason = message.get("reason")
        if not isinstance(reason, str):
            raise ValueError("Expected a relaunch failure reason")
        state = self._relaunches.get(replica)
        if state is None or not state.attempt or state.failed or replica in self.membership:
            return
        # Accept the agreed protocol without attempt, and correlate it when supplied.
        if "attempt" in message and (type(message["attempt"]) is not int
                                     or message["attempt"] != state.attempt):
            return
        state.failed = True
        log(f"RM: relaunch of {replica} attempt {state.attempt} failed: {reason}",
            kind="failure")
        # The sent request already counts as one attempt. Keep its deadline so
        # failure reports and timeouts cannot consume two attempts or cause a burst.

    def _instruction(self, replica: str, state: Recovery) -> dict:
        """Describe the current transfer, or acknowledge a completed join."""
        kind = "ready" if state.ready else ("recover" if state.donor else "initialize")
        message = {"type": kind,
                   "replica_id": replica, "recovery_id": state.recovery_id,
                   "primary_id": self.primary_id}
        if not state.ready:
            message["source_id"] = state.donor
            message["source_address"] = SERVERS[state.donor] if state.donor else None
        return message

    def _coordinate(self) -> None:
        """Invalidate failed transfers and assign ready donors to waiting replicas."""
        for replica, state in self.replicas.items():
            if replica not in self.membership:
                if state.recovery_id:
                    self._send(state.sock, {"type": "recovery_cancelled",
                                           "recovery_id": state.recovery_id})
                state.ready = False
                state.recovery_id = None
                state.donor = None
        if REPLICATION_MODE == "passive" and self._bootstrapped:
            candidates = [name for name in self.membership
                          if name in self.replicas and self.replicas[name].ready]
            # A recovering member must not displace a healthy primary.
            if self.primary_id not in candidates:
                # nobody synchronized: fall back to PRIMARY_ID so it can initialize again
                self.primary_id = candidates[0] if candidates else PRIMARY_ID
        self._publish_topology()
        # active: whoever joins first seeds; passive: PRIMARY_ID seeds and becomes primary
        def may_seed(name: str) -> bool:
            return REPLICATION_MODE == "active" or (
                name == PRIMARY_ID and self.primary_id == PRIMARY_ID)

        for replica, state in self.replicas.items():
            if state.ready:
                continue
            donor = self.replicas.get(state.donor)
            valid = (self._snapshot_received and replica in self.membership
                     and ((state.donor is None and may_seed(replica)) or (
                         donor is not None and donor.ready
                         and (REPLICATION_MODE == "active"
                              or state.donor == self.primary_id))))
            if state.recovery_id and not valid:
                self._send(state.sock, {"type": "recovery_cancelled",
                                       "recovery_id": state.recovery_id})
                state.recovery_id = None
                state.donor = None
            if state.recovery_id or not self._snapshot_received or replica not in self.membership:
                continue
            candidates = [name for name, peer in self.replicas.items()
                          if peer.ready and name in self.membership and name != replica
                          and (REPLICATION_MODE == "active" or name == self.primary_id)]
            # with nobody synchronized there's no state to lose, so one replica starts fresh
            nobody_ready = not any(peer.ready for peer in self.replicas.values())
            seeding = any(peer.recovery_id and peer.donor is None
                          for name, peer in self.replicas.items() if name != replica)
            initialize = nobody_ready and not seeding and may_seed(replica)
            if not candidates and not initialize:
                if not state.waiting_logged:
                    state.waiting_logged = True
                    hint = (f" (waiting for {PRIMARY_ID} (primary) to start)"
                            if nobody_ready and REPLICATION_MODE == "passive" else "")
                    log(f"RM: {replica} waiting for a ready donor{hint}", kind="info")
                continue
            state.waiting_logged = False
            state.donor = sorted(candidates)[0] if candidates else None
            state.recovery_id = uuid4().hex
            if state.donor is None:
                log(f"RM: {replica} is starting the group (first donor)", kind="state")
            else:
                log(f"RM: {replica} recovering from donor {state.donor}", kind="state")
            self._send(state.sock, self._instruction(replica, state))

    def _print_status_if_time(self) -> None:
        """Every few seconds, print who's ready, recovering, waiting, and primary."""
        now = time.monotonic()
        if now < self._next_status:
            return
        self._next_status = now + STATUS_PRINT_INTERVAL
        ready, recovering, waiting = [], [], []
        for name in sorted(self.replicas):
            state = self.replicas[name]
            if name not in self.membership:
                continue
            if state.ready:
                ready.append(name)
            elif state.recovery_id:
                recovering.append(f"{name} <- {state.donor}" if state.donor else f"{name} starting")
            else:
                waiting.append(name)
        parts = []
        if REPLICATION_MODE == "passive":
            parts.append(f"primary {self.primary_id if self.primary_id in ready else 'none'}")
        parts.append(f"ready {', '.join(ready) or 'none'}")
        if recovering:
            parts.append(f"recovering {', '.join(recovering)}")
        if waiting:
            parts.append(f"waiting {', '.join(waiting)}")
        if self._relaunches:
            pending = ", ".join(
                f"{name} (attempt {state.attempt}/{MAX_RELAUNCH_ATTEMPTS}"
                f"{' failed' if state.failed else ''})"
                for name, state in sorted(self._relaunches.items()))
            parts.append(f"pending relaunches {pending}")
        log(f"RM status ({REPLICATION_MODE}): {' | '.join(parts)}", kind="role")

    def _publish_topology(self) -> None:
        """Send election decisions to servers and GFD on membership/readiness changes."""
        if REPLICATION_MODE != "passive" or not self._snapshot_received:
            return
        view = (tuple(self.membership), self.primary_id,
                tuple((name, peer.ready) for name, peer in self.replicas.items()))
        if view == self._last_topology:
            return
        self._last_topology = view
        message = {"type": "membership", "members": list(self.membership),
                   "member_count": self.member_count, "primary_id": self.primary_id}
        for peer in self.replicas.values():
            self._send(peer.sock, message)
        if self._gfd is not None:
            self._send(self._gfd, {"type": "primary_update",
                                   "primary_id": self.primary_id if self._bootstrapped else None})

    def _handle_replica(self, sock: socket.socket, message: dict) -> None:
        """Handle join requests and completion for the current control connection."""
        replica = self._replica(message.get("replica_id"))
        if sock is self._gfd:
            raise ValueError("GFD cannot register as a replica")
        state = self.replicas.get(replica)
        if message["type"] == "join_request":
            if any(peer.sock is sock for name, peer in self.replicas.items() if name != replica):
                raise ValueError("A connection cannot change replica identity")
            if state is None or state.sock is not sock:
                if state is not None:
                    self._close_peer(state.sock)
                state = Recovery(sock)
                self.replicas[replica] = state
                self._last_topology = None
            self._send(sock, {"type": "join_accepted", "replica_id": replica})
            if state.recovery_id:
                self._send(sock, self._instruction(replica, state))
            self._coordinate()
            return
        if state is None or state.sock is not sock:
            raise ValueError("Replica must join on this connection first")
        token = message.get("recovery_id")
        if not token or token != state.recovery_id or not self._snapshot_received:
            self._send(sock, {"type": "recovery_rejected", "recovery_id": token,
                              "reason": "stale recovery"})
            return
        if not state.ready:
            state.ready = True
            log(f"RM: {replica} synchronized and ready", kind="state")
        self._bootstrapped = True
        self._send(sock, self._instruction(replica, state))
        self._coordinate()

    def _handle_message(self, sock: socket.socket, message: object) -> None:
        """Route replica control messages and apply validated GFD updates."""
        if not isinstance(message, dict):
            raise ValueError("Expected a JSON object")
        kind = message.get("type")
        if not isinstance(kind, str):
            raise ValueError("Expected a string message type")
        if kind in {"join_request", "sync_complete"}:
            self._handle_replica(sock, message)
            return
        if kind == "register_gfd":
            if any(state.sock is sock for state in self.replicas.values()):
                raise ValueError("Replica cannot register as GFD")
            if message.get("gfd_id") != "GFD":
                raise ValueError("Expected gfd_id GFD")
            if self._gfd is not None and self._gfd is not sock:
                self._close_peer(self._gfd)
            self._gfd = sock
            self._last_topology = None
            self._snapshot_received = False
            self._coordinate()
            log("GFD registered with RM", kind="registration")
            return
        if sock is not self._gfd:
            raise ValueError("GFD must register before reporting membership")

        if kind == "relaunch_failed":
            self._handle_relaunch_failed(message)
            return

        primary = self.primary_id
        if REPLICATION_MODE != "passive" and "primary_id" in message:
            primary = message["primary_id"]
            if primary is not None:
                primary = self._replica(primary)
        updated = list(self.membership)
        if kind in {"add_replica", "delete_replica"}:
            replica = self._replica(message.get("replica_id"))
            if kind == "add_replica" and replica not in updated:
                updated.append(replica)
            elif kind == "delete_replica" and replica in updated:
                updated.remove(replica)
        elif kind == "membership":
            members = message.get("members")
            if not isinstance(members, list):
                raise ValueError("Expected a members list")
            updated = [self._replica(member) for member in members]
            count = message.get("member_count")
            if (len(set(updated)) != len(updated) or type(count) is not int
                    or count != len(updated)):
                raise ValueError("Invalid membership snapshot count or duplicate members")
        else:
            raise ValueError("Unsupported RM message type")

        # Only a previously observed member disappearing starts a cycle. Initial
        # empty snapshots and duplicate deletes must not launch servers.
        for removed in set(self.membership) - set(updated):
            self._relaunches.setdefault(removed, Relaunch(time.monotonic() + RELAUNCH_DELAY))
            log(f"RM: scheduling relaunch of {removed} in {RELAUNCH_DELAY:g}s", kind="state")
        for member in updated:
            if self._relaunches.pop(member, None) is not None:
                log(f"RM: {member} returned; relaunch complete, awaiting normal recovery",
                    kind="state")

        if primary in self.membership and primary not in updated:
            primary = None
        self.primary_id = primary
        if kind == "membership":
            self._snapshot_received = True
        # Print snapshots even when unchanged, including GFD's initial empty report.
        if kind == "membership" or updated != self.membership:
            self.membership = updated
            self._print_membership()
        self._coordinate()

    def _close_peer(self, sock: socket.socket) -> None:
        """Drop a peer and cancel recovery attempts that depended on it."""
        for replica, state in list(self.replicas.items()):
            if state.sock is sock:
                del self.replicas[replica]
        self._connections.pop(sock, None)
        try:
            self._selector.unregister(sock)
        except KeyError:
            pass
        sock.close()
        if self._gfd is sock:
            self._gfd = None
            self._snapshot_received = False
            log("GFD disconnected; retaining last reported membership until resync",
                kind="failure")
        self._coordinate()

    def serve(self) -> None:
        """Accept peers and service buffered reads and writes until shutdown."""
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
                listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                listener.bind((self.host, self.port))
                listener.listen()
                listener.setblocking(False)
                self._selector.register(listener, selectors.EVENT_READ)
                log(f"RM listening on {self.host}:{listener.getsockname()[1]}")
                self._print_membership()
                while True:
                    self._print_status_if_time()
                    wait = self._wait_timeout()
                    for key, events in self._selector.select(timeout=wait):
                        sock = key.fileobj
                        if sock is listener:
                            peer, _ = listener.accept()
                            self._connections[peer] = BufferedJsonConnection(peer)
                            self._selector.register(peer, selectors.EVENT_READ)
                            continue
                        if sock not in self._connections:
                            continue
                        try:
                            connection = self._connections[sock]
                            if events & selectors.EVENT_WRITE:
                                connection.flush()
                                if not connection.has_pending_output:
                                    self._selector.modify(sock, selectors.EVENT_READ)
                            if not events & selectors.EVENT_READ:
                                continue
                            messages = connection.receive()
                            if messages is None:
                                self._close_peer(sock)
                                continue
                            for message in messages:
                                self._handle_message(sock, message)
                        except BlockingIOError:
                            pass
                        except (OSError, ValueError) as exc:
                            log(f"RM rejected/disconnected peer: {exc}", kind="failure")
                            self._close_peer(sock)
                    self._tick_relaunches()
        finally:
            for sock in list(self._connections):
                self._close_peer(sock)
            self._selector.close()


def main() -> None:
    """Parse listener overrides and start the replication manager."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default=None, help="override RM_HOST")
    parser.add_argument("--port", type=int, default=None, help="override RM_PORT")
    args = parser.parse_args()
    set_process_id("RM")
    manager = ReplicationManager(args.host, args.port)
    try:
        manager.serve()
    except KeyboardInterrupt:
        log("RM shutting down")


if __name__ == "__main__":
    main()
