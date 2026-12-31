"""What the bench scripts share: loopback ports, the timed HTTP call,
nearest-rank percentiles, the machine a run measured on, the storage a run
writes to and the counters of a process's storage reads and memory."""

import collections
import contextlib
import http.client
import json
import math
import os
import platform
import socket
import time
from pathlib import Path


def free_addresses(count):
    """Keep the loopback ports bound until all addresses have been chosen."""
    with contextlib.ExitStack() as stack:
        addresses = []
        for _ in range(count):
            probe = stack.enter_context(socket.socket())
            probe.bind(("127.0.0.1", 0))
            addresses.append(f"127.0.0.1:{probe.getsockname()[1]}")
        return addresses


def free_address():
    return free_addresses(1)[0]


def percentile(ordered, fraction):
    """Nearest rank of sorted values."""
    return ordered[max(0, math.ceil(fraction * len(ordered)) - 1)]


def machine():
    cpu = next(
        (
            line.split(":", 1)[1].strip()
            for line in Path("/proc/cpuinfo").read_text().splitlines()
            if line.startswith("model name")
        ),
        "unknown",
    )
    memory = next(
        int(line.split()[1]) // 1024
        for line in Path("/proc/meminfo").read_text().splitlines()
        if line.startswith("MemTotal")
    )
    return {
        "kernel": platform.release(),
        "cpu": cpu,
        "logical_cpus": os.cpu_count(),
        "memory_mib": memory,
    }


class Server:
    def __init__(self, address):
        self.host, port = address.split(":")
        self.port = int(port)

    def call(self, method, path, key, body=None, timeout=1800):
        """One request on its own connection. The clock starts when the
        connection is made, so the connection is not in the time."""
        headers = {"Authorization": "Bearer " + key, "Content-Type": "application/json"}
        connection = http.client.HTTPConnection(self.host, self.port, timeout=timeout)
        connection.connect()
        started = time.perf_counter()
        # A refusal can answer before the body is sent; the answer is read.
        with contextlib.suppress(BrokenPipeError, ConnectionResetError):
            connection.request(method, path, body, headers)
        response = connection.getresponse()
        answer = response.read()
        elapsed = time.perf_counter() - started
        connection.close()
        with contextlib.suppress(ValueError):
            answer = json.loads(answer)
        return response.status, answer, elapsed


def peak_rss_mib(pid):
    """The highest resident memory of a process so far (`VmHWM`)."""
    for line in Path(f"/proc/{pid}/status").read_text().splitlines():
        if line.startswith("VmHWM:"):
            return round(int(line.split()[1]) / 1024, 1)
    return None


def storage_config(kind, local, prefix):
    """The `[storage]` lines: `local` is the directory of `file://`, `prefix`
    the key prefix under the fixture's bucket or `FYRR_BENCH_S3_URI`."""
    if kind == "local":
        return f'uri = "file://{local}"\n'
    if kind == "fixture":
        env = os.environ
        return (
            'uri = "s3://{}/{}"\nendpoint = "{}"\nallow_http = true\n'
            'access_key_id = {{ env = "FYRR_TEST_S3_ACCESS_KEY_ID" }}\n'
            'secret_access_key = {{ env = "FYRR_TEST_S3_SECRET_ACCESS_KEY" }}\n'.format(
                env["FYRR_TEST_S3_BUCKET"],
                prefix,
                env["FYRR_TEST_S3_ENDPOINT"],
            )
        )
    uri = os.environ["FYRR_BENCH_S3_URI"].rstrip("/")
    region = os.environ.get("FYRR_BENCH_S3_REGION")
    return 'uri = "{}/{}"\n{}'.format(
        uri,
        prefix,
        f'region = "{region}"\n' if region else "",
    )


class Diagnostics:
    """Object-store operations of one process (`FYRR_OBJECT_STORE_DIAGNOSTICS`),
    counted by method since the last `take`."""

    def __init__(self, path):
        self.path = path
        self.seen = 0  # bytes of whole lines already counted

    def take(self):
        if not self.path.exists():
            return collections.Counter()
        with self.path.open("rb") as log:
            log.seek(self.seen)
            data = log.read()
        whole = data[: data.rfind(b"\n") + 1]  # a line still being written waits
        self.seen += len(whole)
        return collections.Counter(json.loads(line)["method"] for line in whole.splitlines())


STORAGE_METRICS = (
    "fyrr_reader_object_store_requests_total",
    "fyrr_reader_object_store_bytes_total",
    "fyrr_reader_mirror_hits_total",
)


def storage_counters(address):
    """What the reader has read from storage since it started, by its metrics."""
    host, port = address.split(":")
    connection = http.client.HTTPConnection(host, int(port), timeout=60)
    connection.request("GET", "/metrics")
    text = connection.getresponse().read().decode()
    connection.close()
    counters = dict.fromkeys(STORAGE_METRICS, 0)
    for line in text.splitlines():
        name = line.split("{")[0].split(" ")[0]
        if name in counters:
            counters[name] += float(line.rsplit(" ", 1)[1])
    return {k.removeprefix("fyrr_reader_"): int(v) for k, v in counters.items()}
