#!/usr/bin/env python3
"""Own a private Redis process for the component probe or existing Redis live test."""

import argparse
import os
from contextlib import closing, contextmanager
from pathlib import Path
import select
import socket
import struct
import subprocess
import tempfile
import time

import rpc_v2_wire as wire

REDIS = Path("/usr/bin/redis-server")
PROFILES = Path(__file__).resolve().parents[1] / "scripts/ci/run_test_profile.sh"


@contextmanager
def owned_process(*args, **kwargs):
    with subprocess.Popen(args, **kwargs) as proc:
        try:
            yield proc
        finally:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=2)


@contextmanager
def local_redis():
    with tempfile.TemporaryDirectory(prefix="bbt-redis-") as directory:
        root = Path(directory)
        with socket.socket() as reserved:
            reserved.bind(("127.0.0.1", 0))
            port = reserved.getsockname()[1]
        ready = root / "ready.sock"
        with owned_process(REDIS, "--bind", "127.0.0.1", "--port", str(port),
                           "--dir", directory, "--save", "", "--appendonly", "no",
                           "--daemonize", "no", "--pidfile", str(root / "redis.pid"),
                           "--unixsocket", str(ready), "--unixsocketperm", "700",
                           stdin=subprocess.DEVNULL) as redis:
            deadline = time.monotonic() + 3
            # Check the subprocess's private socket, never an unrelated TCP server
            # that might take the port between bind(0) and redis-server startup.
            while redis.poll() is None and time.monotonic() < deadline:
                try:
                    with socket.socket(socket.AF_UNIX) as sock:
                        sock.settimeout(0.2)
                        sock.connect(str(ready))
                        sock.sendall(b"PING\r\n")
                        with sock.makefile("rb") as stream:
                            if stream.readline(64) != b"+PONG\r\n":
                                raise RuntimeError("private Redis readiness PING did not return PONG")
                    break
                except (FileNotFoundError, ConnectionRefusedError):
                    time.sleep(0.01)
            else:
                raise RuntimeError(f"private Redis did not start on port {port}: rc={redis.poll()}")
            print(f"private Redis ready: pid={redis.pid} 127.0.0.1:{port}", flush=True)
            yield port
    print(f"private Redis reaped and directory removed: pid={redis.pid}, dir={directory}", flush=True)


def expect_line(proc, prefix):
    deadline = time.monotonic() + 5
    line = bytearray()
    while (left := deadline - time.monotonic()) > 0:
        if not select.select([proc.stdout], [], [], left)[0]:
            break
        byte = proc.stdout.read(1)
        if not byte:
            break
        line += byte
        if byte == b"\n":
            print(line.decode(errors="replace").rstrip(), flush=True)
            if line.startswith(prefix):
                return bytes(line).rstrip()
            line.clear()
    raise RuntimeError(f"component probe did not emit {prefix!r}: rc={proc.poll()}")


def rpc_ping(port, phase):
    with closing(wire.V2Client(port, f"redis-component-{phase}", timeout=2)) as client:
        if not client.handshake(expected_peer="redis-component-probe"):
            raise RuntimeError(f"{phase}: V2 handshake failed")
        schema = "bbt.rpc.positional/v1"
        service = "redis.independent"
        reply = client.call(service, "ping", payload=b"\x00" * 4, request_id=phase,
                            request_schema=schema, response_schema=schema, budget_ms=1500)
        if (reply.get("service"), reply.get("method"), reply.get("request_id"),
            reply.get("outcome"), reply.get("payload")) != (
                service, "ping", phase, "success", struct.pack("<IBIi", 1, 2, 4, 29)):
            raise RuntimeError(f"{phase}: unexpected RPC reply: {reply!r}")
        print(f"RPC {phase}: fresh V2 session, ping=29", flush=True)


def shared_host(probe, redis_port):
    with owned_process(probe, str(redis_port), stdin=subprocess.PIPE,
                       stdout=subprocess.PIPE, bufsize=0) as proc:
        ready = expect_line(proc, b"ready=127.0.0.1:")
        rpc_port = int(ready.rsplit(b":", 1)[1])
        rpc_ping(rpc_port, "before-uninstall")
        proc.stdin.write(b"r")
        expect_line(proc, b"redis-uninstalled=Closed")
        # Re-dial rather than only reusing a TCP connection established before uninstall.
        rpc_ping(rpc_port, "after-uninstall")
        proc.stdin.write(b"s")
        output, _ = proc.communicate(timeout=5)
        print(output.decode(errors="replace"), end="", flush=True)
        if proc.returncode:
            raise subprocess.CalledProcessError(proc.returncode, proc.args)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--component", nargs=2, metavar=("LIFECYCLE", "PROBE"))
    mode.add_argument("--live", metavar="BUILD_DIR")
    args = parser.parse_args()
    if args.component:
        subprocess.run([args.component[0]], check=True, timeout=20)
    if not os.access(REDIS, os.X_OK):
        if args.live:
            raise SystemExit(f"BLOCKED: {REDIS} is not executable")
        print(f"AC4 live portion not run: {REDIS} is not executable; component lifecycle cases only")
        return
    with local_redis() as port:
        if args.component:
            shared_host(args.component[1], port)
        else:
            subprocess.run(["bash", PROFILES, "--build-dir", args.live, "--profile", "focused",
                            "--regex", r"^framework\.resource_live_redis$", "--require-count", "1",
                            "--junit", str(Path(args.live) / "junit-resource-live-redis.xml")],
                           check=True, timeout=125,
                           env={**os.environ, "BBT_TEST_REDIS_ADDR": f"127.0.0.1:{port}"})


if __name__ == "__main__":
    main()
