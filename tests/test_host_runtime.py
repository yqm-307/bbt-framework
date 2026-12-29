#!/usr/bin/env python3
"""Independent processes for the native host lifecycle; no external services."""

import errno
import os
import re
import selectors
import socket
import struct
import subprocess
import sys
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing

import rpc_wire as wire

NOT_FOUND = 11  # RPC_ERROR_CODE_NOT_FOUND in the pinned session_frame.proto.
CLOSED = 4  # RPC_ERROR_CODE_CLOSED in the pinned session_frame.proto.


class HostRuntimeTests(unittest.TestCase):
    def run_probe(self, mode, *args, code, limit=3):
        start = time.monotonic()
        try:
            result = subprocess.run([PROBE, mode, *args], stdin=subprocess.DEVNULL,
                                    stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                    text=True, timeout=5)
        except subprocess.TimeoutExpired as exc:
            self.fail(f"{mode}: killed after {exc.timeout}s; output={exc.output!r}")
        elapsed = time.monotonic() - start
        print(f"{mode}: exit={result.returncode} elapsed={elapsed:.3f}s\n{result.stdout}", flush=True)
        self.assertEqual(result.returncode, code, result.stdout)
        self.assertLess(elapsed, limit, result.stdout)
        self.assertNotIn("probe failure:", result.stdout)
        return result.stdout

    def test_unpublished_keeps_main_exit_code_and_does_not_run(self):
        trace = self.run_probe("unpublished", code=42, limit=2)
        self.assertIn("main-return=42-no-publication", trace)
        self.assertIn("host=0 runs=0 native-main=1 pending=0", trace)

    def test_port_conflict_reports_bind_error_without_waiting_for_start_budget(self):
        with socket.socket() as occupied:
            occupied.bind(("127.0.0.1", 0))
            occupied.listen()
            trace = self.run_probe("conflict", str(occupied.getsockname()[1]), code=1)
        self.assertIn("host=1 runs=1 native-main=1 pending=0", trace)
        self.assertIn("main-observed-bind-failure", trace)
        self.assertIn(f"run-error={os.strerror(errno.EADDRINUSE)}", trace)

    def test_engine_failure_wakes_the_registered_main_wait(self):
        trace = self.run_probe("early", code=1)
        self.assertIn("shutdown-wait-registered fault=injected", trace)
        self.assertIn("main-observed-network-failure", trace)
        cause = re.search(r"^run-error=(.+)$", trace, re.MULTILINE)
        self.assertIsNotNone(cause, trace)
        self.assertIn(f"CoWaitShutdownRequest: network engine exited: {cause[1]}\n", trace)
        self.assertIn("host=1 runs=1 native-main=1 pending=0", trace)

    def test_pending_engine_keeps_ownership_and_finalizes_same_instance(self):
        trace = self.run_probe("pending", code=1)
        self.assertIn("pending-engine-running", trace)
        self.assertIn("host=1 runs=1 native-main=1 pending=1", trace)
        self.assertIn("first-reclaim=Closing owner-retained", trace)
        self.assertIn("retry-reclaim=Stopped owner-released pending=0", trace)

    def test_two_services_on_one_listener_stop_independently(self):
        start = time.monotonic()
        peer_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        peer_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        peer_sock.bind(("127.0.0.1", 0))
        peer_sock.listen(4)
        peer_sock.settimeout(0.2)
        peer_port = peer_sock.getsockname()[1]
        peer_stop = threading.Event()
        peer_calls = []

        def serve_peer():
            while not peer_stop.is_set():
                try:
                    conn, _ = peer_sock.accept()
                except socket.timeout:
                    continue
                except OSError:
                    break
                with conn:
                    conn.settimeout(5.0)
                    stream = wire.FrameStream(conn)
                    try:
                        epoch = wire.server_handshake(
                            stream, "host-runtime-peer", 2000, 9911,
                            expected_peer="host-runtime-probe")
                        while not peer_stop.is_set():
                            frame = stream.read(allow_eof=True)
                            if frame is None:
                                break
                            if frame.get("kind") == wire.KIND_CALL:
                                peer_calls.append(frame)
                                stream.send({
                                    "kind": wire.KIND_RESPONSE,
                                    "traffic": wire.TRAFFIC_SERVICE,
                                    "session_epoch": epoch,
                                    "request_id": frame["request_id"],
                                    "service": frame["service"],
                                    "method": frame["method"],
                                    "reply": wire.REPLY_REQUIRED,
                                    "request_schema": frame["request_schema"],
                                    "response_schema": frame["response_schema"],
                                    "outcome": "success",
                                    "payload": struct.pack("<IBIi", 1, 2, 4, 29),
                                })
                    except Exception:
                        break

        peer_thread = threading.Thread(target=serve_peer, daemon=True)
        peer_thread.start()
        proc = subprocess.Popen([PROBE, "services", f"127.0.0.1:{peer_port}"], stdin=subprocess.PIPE,
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, bufsize=0)
        trace = bytearray()
        cursor = 0

        def expect_line(prefix):
            nonlocal cursor
            deadline = time.monotonic() + 5
            with selectors.DefaultSelector() as selector:
                selector.register(proc.stdout, selectors.EVENT_READ)
                while True:
                    end = trace.find(b"\n", cursor)
                    if end >= 0:
                        line = trace[cursor:end]
                        cursor = end + 1
                        if line.startswith(prefix):
                            return line
                        continue
                    left = deadline - time.monotonic()
                    if left <= 0 or not selector.select(left):
                        self.fail(f"timed out waiting for {prefix!r}")
                    chunk = os.read(proc.stdout.fileno(), 4096)
                    if not chunk:
                        self.fail(f"child exited before {prefix!r}")
                    trace.extend(chunk)

        def call(client, service, request_id, method="ping", budget_ms=1500):
            schema = "bbt.rpc.positional/v1"
            reply = client.call(service, method, payload=b"\x00" * 4, request_id=request_id,
                                request_schema=schema, response_schema=schema, budget_ms=budget_ms)
            self.assertEqual((reply.get("service"), reply.get("method"), reply.get("request_id")),
                             (service, method, request_id), reply)
            return reply

        def check_value(reply, value):
            self.assertEqual(reply.get("outcome"), "success", reply)
            # Positional wire: one arg, signed-int tag, 4-byte value, all little endian.
            self.assertEqual(reply.get("payload"), struct.pack("<IBIi", 1, 2, 4, value), reply)
            print(f"RPC {reply['service']}/{reply['request_id']}: {value}", flush=True)

        def check_ping(client, service, request_id, value):
            check_value(call(client, service, request_id), value)

        def ordered_count(client, seq):
            schema = "bbt.rpc.positional/v1"
            return client.call(
                "probe.ordered", "count", payload=struct.pack("<IBIi", 1, 2, 4, 7),
                request_id=f"existing-{seq}", request_schema=schema, response_schema=schema,
                budget_ms=1500, metadata=[("fw.producer_id", "existing-producer"),
                                          ("fw.producer_epoch", "existing-origin"),
                                          ("fw.receiver_epoch", "existing-destination"),
                                          ("fw.sequence", str(seq))],
            )

        def check_rejected(client, service, request_id, code):
            reply = call(client, service, request_id)
            error = wire.error_of(reply)
            self.assertIsNotNone(error, reply)
            self.assertEqual(error.get("code"), code, reply)
            print(f"RPC {service}/{request_id}: rejected ({code})", flush=True)

        try:
            ready = expect_line(b"ready=127.0.0.1:")
            port = int(ready.rsplit(b":", 1)[1])
            with closing(wire.V2Client(port, "host-runtime-parent", timeout=2)) as client:
                self.assertNotEqual(client.handshake(expected_peer="host-runtime-probe"), 0)
                check_ping(client, "probe.first", "first-before", 17)
                check_ping(client, "probe.second", "second-before", 29)
                check_value(ordered_count(client, 1), 1)
                proc.stdin.write(b"p")
                expect_line(b"first-paused")
                check_rejected(client, "probe.first", "first-paused", CLOSED)
                check_ping(client, "probe.second", "second-during-pause", 29)
                proc.stdin.write(b"r")
                expect_line(b"first-resumed")
                check_ping(client, "probe.first", "first-resumed", 17)
                proc.stdin.write(b"t")
                expect_line(b"first-stopped")
                check_ping(client, "probe.second", "second-after-stop", 29)
                proc.stdin.write(b"u")
                expect_line(b"first-uninstalled")
                # Still on the original TCP session with the same listener.
                check_ping(client, "probe.second", "second-after", 29)
                check_rejected(client, "probe.first", "first-after", NOT_FOUND)
                with (closing(wire.V2Client(port, "host-runtime-held", timeout=5)) as held_client,
                      ThreadPoolExecutor(max_workers=1) as executor):
                    self.assertNotEqual(held_client.handshake(expected_peer="host-runtime-probe"), 0)
                    held = executor.submit(call, held_client, "probe.second", "held-across-hot-start", "hold", 4500)
                    expect_line(b"held-request-entered")
                    proc.stdin.write(b"h")
                    expect_line(b"hot-installed")
                    check_rejected(client, "probe.hot", "hot-not-started", NOT_FOUND)
                    check_rejected(client, "probe.failed", "bad-not-started", NOT_FOUND)
                    check_ping(client, "probe.second", "second-after-install", 29)
                    self.assertEqual(peer_calls, [], "Installed service sent a request to the peer")
                    proc.stdin.write(b"a")
                    ticket = expect_line(b"ordered-ticket-sent=").split(b"=", 1)[1].decode()
                    expect_line(b"hot-started failed-phase=start")
                    self.assertEqual(len(peer_calls), 1)
                    self.assertEqual(peer_calls[0]["request_id"], ticket)
                    self.assertEqual(dict(peer_calls[0]["metadata"])["fw.sequence"], "1")
                    check_rejected(client, "probe.failed", "bad-failed", NOT_FOUND)
                    check_ping(client, "probe.hot", "hot-started", 41)
                    check_value(call(client, "probe.hot", "hot-outbound", "forward"), 29)
                    self.assertEqual([(frame["service"], frame["method"]) for frame in peer_calls],
                                     [("probe.peer", "ping"), ("probe.peer", "ping")])
                    check_ping(client, "probe.second", "second-after-failure", 29)
                    self.assertFalse(held.done(), "the pre-existing handler must still be held")
                    proc.stdin.write(b"x")
                    expect_line(b"failed-uninstalled")
                    check_ping(client, "probe.hot", "hot-after-cleanup", 41)
                    proc.stdin.write(b"z")
                    expect_line(b"hot-uninstalled")
                    check_value(held.result(timeout=5), 29)
                    check_rejected(client, "probe.hot", "hot-after-uninstall", NOT_FOUND)
                    check_value(ordered_count(client, 1), 1)
                    check_value(ordered_count(client, 2), 2)
                    check_ping(client, "probe.second", "second-after-cleanup", 29)
            proc.stdin.write(b"s")
            tail, _ = proc.communicate(timeout=5)
            trace.extend(tail)
            self.assertEqual(proc.returncode, 0, trace)
            self.assertRegex(trace, rb"app-stopped-before-engine\n(?:[^\n]*\n)*host=0 runs=1 native-main=1 pending=0\nengine-stopped")
        finally:
            peer_stop.set()
            peer_sock.close()
            peer_thread.join(timeout=2)
            if proc.poll() is None:
                proc.kill()
                tail, _ = proc.communicate(timeout=2)
                trace.extend(tail)
            proc.stdin.close()
            proc.stdout.close()
            print(f"services: exit={proc.returncode} elapsed={time.monotonic() - start:.3f}s\n"
                  f"{trace.decode(errors='replace')}", flush=True)


if __name__ == "__main__":
    PROBE = sys.argv.pop(1)
    unittest.main(verbosity=2)
