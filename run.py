#!/usr/bin/env python3
"""Runs the gRPC interop tests of poem-grpc. Run setup.sh first.

Prints a table of the results, also to $GITHUB_STEP_SUMMARY, and fails if one
isn't the expected one. With --report, it only fails if a server doesn't start.
"""

import argparse
import concurrent.futures
import contextlib
import os
import pathlib
import socket
import subprocess
import sys
import time

ROOT = pathlib.Path(__file__).resolve().parent
BUILD = ROOT / "build"
LOGS = BUILD / "logs"
TARGET = pathlib.Path(os.environ.get("CARGO_TARGET_DIR", ROOT / "poem/target"))
POEM = TARGET / "release"
GO = BUILD / "go"
CERTS = BUILD / "certs"
JAVA = ["java", "-cp", f"{BUILD}/java/*"]

CASES = [
    "empty_unary",
    "large_unary",
    "client_streaming",
    "server_streaming",
    "ping_pong",
    "empty_stream",
    "custom_metadata",
    "status_code_and_message",
    "special_status_message",
    "unimplemented_method",
    "unimplemented_service",
    "cancel_after_begin",
    "cancel_after_first_response",
    "timeout_on_sleeping_server",
]
SOAK = ["rpc_soak", "channel_soak"]
CLIENT_COMPRESSED = ["client_compressed_unary", "client_compressed_streaming"]
COMPRESSED = CLIENT_COMPRESSED + ["server_compressed_unary", "server_compressed_streaming"]
# Cases of our own, for problems the official ones don't find.
LOAD = [
    "concurrent_large_unary",
    "many_small_requests",
    "many_small_responses",
    "many_deadlines",
]
# Streams that end early or out of turn, which the official cases don't check.
STREAMS = ["half_duplex", "error_in_request", "error_in_response"]
# These need a server that records how a call ends.
SERVER_SEES = [
    "server_sees_request_error",
    "server_sees_cancel_after_begin",
    "server_sees_cancel_after_first_response",
    "server_sees_cancel_of_responses",
]
# In the order of the ports that the HTTP/2 server gives them.
HTTP2 = [
    "data_frame_padding",
    "goaway",
    "max_streams",
    "no_df_padding_sanity_test",
    "ping",
    "rst_after_data",
    "rst_after_header",
    "rst_during_data",
]

# (group, case) -> why it fails.
EXPECTED_FAILURES = {
    ("poem → grpc-java", case): "grpc-java's server accepts what it should reject, also from its own client"
    for case in CLIENT_COMPRESSED
}
EXPECTED_FAILURES |= {
    ("grpc-java → grpc-java (control)", case): "grpc-java's server accepts what it should reject"
    for case in CLIENT_COMPRESSED
}
EXPECTED_FAILURES |= {
    (
        "poem → grpc-java, 2 streams per connection",
        "max_concurrent_streams_connection_scaling",
    ): "optional: poem uses one connection per client",
    (
        "grpc-go → slow poem handler, default window",
        "20,000 small messages",
    ): "h2 limits unread small frames, see the docs of `RouteGrpc`",
}

# (group, case) -> (error, why it may fail with it, depending on the timing).
SMALL_FRAMES = (
    "too_many_data_frames",
    "the client reads small frames too late, see README.md",
)
KNOWN_RACES = {
    ("poem → grpc-java", "many_deadlines"): (
        "unspecific protocol error detected",
        "grpc-java sends HEADERS after RST_STREAM, see README.md",
    ),
    ("poem → grpc-go", "many_small_responses"): SMALL_FRAMES,
    ("poem → grpc-java", "many_small_responses"): SMALL_FRAMES,
    ("poem → grpc's HTTP/2 server", "data_frame_padding"): SMALL_FRAMES,
    ("poem → grpc's HTTP/2 server", "no_df_padding_sanity_test"): SMALL_FRAMES,
}


class Servers:
    def __init__(self):
        self.processes = []

    def start(self, name, command, ports=1):
        """Starts `command`, with `{port}` replaced, and returns its port."""
        port = free_ports(ports)
        log = open(LOGS / f"server-{name}.log", "w")
        command = [str(arg).replace("{port}", str(port)) for arg in command]
        cwd = BUILD / "http2_server" if name == "http2" else ROOT
        process = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT, cwd=cwd)
        self.processes.append(process)
        deadline = time.monotonic() + 30
        for offset in range(ports):
            while not is_open(port + offset):
                if process.poll() is not None or time.monotonic() > deadline:
                    sys.exit(f"{name} didn't start, see {log.name}")
                time.sleep(0.1)
        return port

    def stop(self):
        for process in self.processes:
            process.kill()
        for process in self.processes:
            process.wait()


def is_open(port):
    with contextlib.suppress(OSError), socket.create_connection(("127.0.0.1", port), 1):
        return True
    return False


next_port = 23000


def free_ports(count):
    """The first of `count` free ports in a row."""
    global next_port
    while True:
        first = next_port
        next_port += count
        if not any(is_open(first + offset) for offset in range(count)):
            return first


def run(group, case, command, env=None, timeout=40):
    """Returns (passed, error)."""
    name = "".join(c if c.isalnum() else "-" for c in f"{group}-{case}")
    command = [str(arg) for arg in command]
    with open(LOGS / f"{name}.log", "w+") as log:
        try:
            code = subprocess.run(
                command,
                stdout=log,
                stderr=subprocess.STDOUT,
                env={**os.environ, **(env or {})},
                timeout=timeout,
            ).returncode
        except subprocess.TimeoutExpired:
            return False, f"no result after {timeout} s"
        if code == 0:
            return True, ""
        log.seek(0)
        lines = [line.strip() for line in log if line.strip()]
        errors = [line for line in lines if "Exception" in line or "FAIL" in line]
        return False, (errors or lines or [f"exit code {code}"])[0 if errors else -1]


def poem_client(uri, case, env=None):
    return [POEM / "client", uri, case], env


def go_client(port, case, *options):
    return [
        GO / "client",
        "--server_host=127.0.0.1",
        f"--server_port={port}",
        f"--test_case={case}",
        "--soak_iterations=50",
        *options,
    ], None


def java_client(port, case):
    return [
        *JAVA,
        "io.grpc.testing.integration.TestServiceClient",
        "--server_host=127.0.0.1",
        f"--server_port={port}",
        "--use_tls=false",
        f"--test_case={case}",
    ], None


def start_servers(servers):
    java = [*JAVA, "io.grpc.testing.integration.TestServiceServer", "--port={port}"]
    java.append("--use_tls=false")
    tls = [f"--tls_cert_file={CERTS}/server.pem", f"--tls_key_file={CERTS}/server.key"]
    poem = [POEM / "server", "{port}"]
    http2 = [BUILD / "venv/bin/python", "http2_test_server.py", "--base_port={port}"]
    return {
        "poem": servers.start("poem", poem),
        "poem-gzip": servers.start("poem-gzip", [*poem, "gzip"]),
        "poem-tls": servers.start("poem-tls", [*poem, f"tls={CERTS}"]),
        "poem-slow": servers.start("poem-slow", [*poem, "delay=1000"]),
        "poem-slow-window": servers.start(
            "poem-slow-window", [*poem, "delay=1000", f"window={16 << 20}"]
        ),
        "go": servers.start("go", [GO / "server", "--port={port}"]),
        "go-tls": servers.start("go-tls", [GO / "server", "--port={port}", "--use_tls", *tls]),
        "go-recorder": servers.start("go-recorder", [GO / "recorder", "127.0.0.1:{port}"]),
        "java": servers.start("java", java),
        "java-2": servers.start("java-2", [*java, "--max_concurrent_streams_limit=2"]),
        "http2": servers.start("http2", http2, ports=len(HTTP2)),
    }


def groups(ports):
    """The cases of each group, as (case, (command, environment))."""
    uri = {name: f"http://127.0.0.1:{port}" for name, port in ports.items()}
    ca = {"CA_CERT": str(CERTS / "ca.pem")}
    go_tls = [
        "--use_tls",
        "--use_test_ca",
        f"--ca_file={CERTS}/ca.pem",
        "--server_host_override=localhost",
    ]
    http2_ports = [(case, ports["http2"] + i) for i, case in enumerate(HTTP2)]

    def poem(server, cases):
        return [(case, poem_client(uri[server], case)) for case in cases]

    small = "20,000 small messages"
    return {
        "grpc-go → poem": [
            *((case, go_client(ports["poem"], case)) for case in CASES + SOAK),
            (small, ([GO / "small", f"127.0.0.1:{ports['poem-slow-window']}"], None)),
            # A Go client can only cancel a request, not end it with an error.
            *(
                (case, ([GO / "streams", f"127.0.0.1:{ports['poem']}", case], None))
                for case in STREAMS + SERVER_SEES
                if "request" not in case
            ),
        ],
        "grpc-go → poem, TLS": [
            (case, go_client(ports["poem-tls"], case, *go_tls)) for case in CASES + SOAK
        ],
        "grpc-java → poem, gzip": [
            (case, java_client(ports["poem-gzip"], case)) for case in CASES + COMPRESSED
        ],
        "poem → grpc-go": poem("go", CASES + SOAK + LOAD + STREAMS)
        + poem("go-recorder", SERVER_SEES),
        "poem → grpc-go, TLS": [
            (case, poem_client(f"https://localhost:{ports['go-tls']}", case, ca))
            for case in ["large_unary", "client_streaming", "server_streaming", "ping_pong"]
        ],
        "poem → grpc-java": poem("java", CASES + SOAK + COMPRESSED + LOAD + STREAMS),
        "poem → poem": poem("poem", CASES + SOAK + LOAD + STREAMS + SERVER_SEES),
        "poem → poem, gzip": poem("poem-gzip", COMPRESSED),
        "poem → grpc's HTTP/2 server": [
            (case, poem_client(f"http://127.0.0.1:{port}", case)) for case, port in http2_ports
        ],
        "poem → grpc-java, 2 streams per connection": poem(
            "java-2", ["max_concurrent_streams_connection_scaling"]
        ),
        "grpc-go → slow poem handler, default window": [
            (small, ([GO / "small", f"127.0.0.1:{ports['poem-slow']}"], None))
        ],
        "grpc-java → grpc-java (control)": [
            (case, java_client(ports["java"], case)) for case in COMPRESSED
        ],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report", action="store_true", help="expect nothing")
    parser.add_argument("--jobs", type=int, default=max(2, (os.cpu_count() or 2) // 2))
    args = parser.parse_args()

    LOGS.mkdir(parents=True, exist_ok=True)
    servers = Servers()
    try:
        tests = groups(start_servers(servers))
        with concurrent.futures.ThreadPoolExecutor(args.jobs) as pool:
            results = {
                group: [
                    (case, pool.submit(run, group, case, *command)) for case, command in cases
                ]
                for group, cases in tests.items()
            }
    finally:
        servers.stop()

    rows, details, unexpected = [], [], 0
    for group, cases in results.items():
        passed = 0
        for case, result in cases:
            ok, error = result.result()
            passed += ok
            reason = None if args.report else EXPECTED_FAILURES.get((group, case))
            known_error, race = KNOWN_RACES.get((group, case), (None, None))
            if not ok and not args.report and known_error and known_error in error:
                reason = race
            if ok and reason is None:
                continue
            error = error.replace("|", "\\|")[:300]
            if ok:
                error = "passed, but isn't expected to"
            elif reason:
                kind = "known race" if reason == race else "expected"
                error = f"{kind}: {reason}. `{error}`"
            else:
                error = f"`{error}`"
            unexpected += ok or reason is None
            details.append(f"| {group} | {case} | {error} |")
        rows.append(f"| {group} | {passed} / {len(cases)} |")

    report = ["| Client → server | Passed |", "| --- | --- |", *rows]
    if details:
        report += ["", "| Failed | Case | Error |", "| --- | --- | --- |", *details]
    if not args.report:
        report += ["", f"**{unexpected} unexpected results**"]
    print("\n".join(report))
    if summary := os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(summary, "a") as file:
            file.write("\n".join(report) + "\n")
    return int(unexpected > 0 and not args.report)


if __name__ == "__main__":
    sys.exit(main())
