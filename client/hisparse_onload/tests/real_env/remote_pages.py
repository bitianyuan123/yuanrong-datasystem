# Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Two-host page fetch behind the transfer hook of the reference store: latency, capacity, versions, faults.

    python3 remote_pages.py --self-check                      # both transports on this host, no network
    python3 remote_pages.py --role server --port 9376 [--pages 4096 --page-bytes 41776]
    python3 remote_pages.py --role client --server HOST:9376 --rounds 20
    python3 remote_pages.py --role seed --worker HOST:31501 [--pages 4096]        # DataSystem transport
    python3 remote_pages.py --role client --transport datasystem --worker HOST:31501 --rounds 20

The authority owns the pages; the client's DataSystem window is smaller than the page set. A fetch asks for
(key, version) and the bytes arrive behind the store's transfer. Three transports plug into the same fetch
contract: a TCP page server, DataSystem itself (its worker holds the pages and moves them over URMA when
they belong to the other host), and URMA, which is attached once the stack is installed on both hosts.

What a 24 GB 4090D cannot do is run the real sparse-attention model, so these numbers describe the data
path (page latency, local capacity, PCIe bytes), not model latency.
"""
from __future__ import annotations

import argparse
import json
import socket
import struct
import sys
import threading
import time
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
import env  # noqa: E402

env.ensure_sdk()

from yr.datasystem.hisparse_onload.contract import (  # noqa: E402
    Access, AckLevel, GatherPlan, Locality, Manifest, ObjectRef, RowLayout, ShardRef, Status,
)
from yr.datasystem.hisparse_onload.native_backend import NativeBackend  # noqa: E402

HEADER = struct.Struct("<i")
REPLY = struct.Struct("<iiqq")
DROP_KEY = "fault-drop"


def page_content(index: int, version: int, page_bytes: int) -> bytes:
    return np.random.default_rng([index, version]).integers(0, 256, size=page_bytes, dtype=np.uint8).tobytes()


class PageServer:
    """Authoritative pages keyed by name; version 1 unless bumped."""

    def __init__(self, pages: int, page_bytes: int):
        self.page_bytes = page_bytes
        self.pages = {f"page-{index}": (1, page_content(index, 1, page_bytes)) for index in range(pages)}
        self.lock = threading.Lock()
        self.socket = None

    def serve(self, host: str = "127.0.0.1", port: int = 0) -> int:
        self.socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.socket.bind((host, port))
        self.socket.listen(64)
        threading.Thread(target=self._accept, daemon=True).start()
        return self.socket.getsockname()[1]

    def _accept(self) -> None:
        while True:
            try:
                connection, _ = self.socket.accept()
            except OSError:
                return
            threading.Thread(target=self._serve, args=(connection,), daemon=True).start()

    def _serve(self, connection: socket.socket) -> None:
        with connection:
            while True:
                head = self._read(connection, HEADER.size)
                if head is None:
                    return
                key = self._read(connection, HEADER.unpack(head)[0]).decode()
                if key == DROP_KEY:
                    return
                with self.lock:
                    entry = self.pages.get(key)
                if entry is None:
                    connection.sendall(REPLY.pack(1, 0, -1, 0))
                    continue
                version, payload = entry
                connection.sendall(REPLY.pack(0, version, len(payload), 0) + payload)

    @staticmethod
    def _read(connection: socket.socket, size: int):
        data = bytearray()
        while len(data) < size:
            chunk = connection.recv(size - len(data))
            if not chunk:
                return None
            data.extend(chunk)
        return bytes(data)


class RemoteFetcher:
    """Fetch hook of a page store.

    A reference the store has never seen, or whose version the authority has moved, is registered from the
    authority: a local copy of another version is dropped first, because a leased or published version is
    never replaced in place. A reference whose version the store already knows has a transfer in flight; it
    is completed and its manifest published, which makes the page visible to later lookups.
    """

    def __init__(self, address, backend: NativeBackend, transport: str = "tcp", page_bytes: int = 0):
        if transport != "tcp":
            raise SystemExit("The URMA transport is attached to this fetch contract once the stack is installed.")
        self.address = address
        self.backend = backend
        self.page_bytes = page_bytes
        self.lock = threading.Lock()

    def __call__(self, references) -> None:
        with self.lock:
            waiting = []
            for reference in references:
                hint = self.backend.resolve([reference.key])[0]
                current = hint.locality != Locality.MISSING and hint.content_version == reference.content_version
                if current:
                    waiting.append(reference)
                else:
                    self._register(reference)
            for reference in waiting:
                self.backend.finish_transfer(reference.key, reference.content_version, True)
                self._publish(reference)

    def _publish(self, reference: ObjectRef) -> None:
        self.backend.publish_manifest(
            Manifest(reference.key, "remote", 0, (ShardRef(reference.key, reference.content_version, self.page_bytes, 0),)),
            AckLevel.OWNER)

    def _register(self, reference: ObjectRef) -> None:
        with socket.create_connection(self.address, timeout=30) as connection:
            key = reference.key.encode()
            connection.sendall(HEADER.pack(len(key)) + key)
            head = self._read(connection, REPLY.size)
            status, version, length = (1, 0, 0) if head is None else REPLY.unpack(head)[:3]
            payload = self._read(connection, length) if status == 0 else b""
        ok = status == 0 and version == reference.content_version and len(payload) == length
        if ok:
            self.backend.evict(reference.key)
            ok = self.backend.set_remote_copy(reference.key, version, np.frombuffer(payload, dtype=np.uint8)) == Status.OK
            if ok and self.backend.locality(reference.key) == Locality.LOCAL:
                self._publish(reference)
        if not ok:
            self.backend.finish_transfer(reference.key, reference.content_version, False)

    @staticmethod
    def _read(connection: socket.socket, size: int):
        data = bytearray()
        while len(data) < size:
            chunk = connection.recv(size - len(data))
            if not chunk:
                return None
            data.extend(chunk)
        return bytes(data)


class MemoryWorker:
    """Stands in for a DataSystem worker on this host: the calls the source makes, pages held in memory."""

    def __init__(self, pages):
        self.pages = pages
        self.reads = 0

    def exist(self, keys):
        return [key in self.pages for key in keys]

    def get_read_only_buffers(self, keys, timeout_ms=0):
        self.reads += 1
        return [None if key not in self.pages else _View(self.pages[key]) for key in keys]


class _View:
    def __init__(self, data):
        self.data = data

    def immutable_data(self):
        return memoryview(self.data)


def fetch_hook(backend: NativeBackend, transport: str, address, page_bytes: int, worker=None):
    """The fetch contract of the store, backed by one transport."""
    if transport == "datasystem":
        from yr.datasystem.hisparse_onload.datasystem_source import DataSystemSource

        if worker is None:
            host, port = address.rsplit(":", 1)
            return DataSystemSource.connect(backend, host, int(port), page_bytes)
        return DataSystemSource(backend, worker, page_bytes)
    return RemoteFetcher(address, backend, transport, page_bytes)


def seed(address: str, pages: int, page_bytes: int) -> int:
    """Puts the authoritative pages into a DataSystem worker for a run whose transport is DataSystem."""
    from yr.datasystem.kv_client import KVClient

    host, port = address.rsplit(":", 1)
    client = KVClient(host, int(port))
    client.init()
    # One mset takes at most 2000 keys, and each value must stay below 500 KiB.
    for first in range(0, pages, 2000):
        keys = [f"page-{index}" for index in range(first, min(first + 2000, pages))]
        client.mset(keys, [page_content(index, 1, page_bytes) for index in range(first, first + len(keys))])
    print(f"seeded {pages} pages of {page_bytes} bytes", flush=True)
    return 0


def read_page(backend: NativeBackend, key: str, version: int, page_bytes: int, budget: int) -> np.ndarray:
    """Makes the page local if it was evicted, then reads it under a lease."""
    if backend.locality(key) != 0:
        assert fetch_and_poll(backend, [ObjectRef(key, version)], budget) == [Status.OK]
    status, lease = backend.acquire_read(ObjectRef(key, version), version)
    assert status == Status.OK, status.name
    status, binding = backend.bind(lease, Access.READ)
    assert status == Status.OK, status.name
    destination = np.full(page_bytes, 0xEE, dtype=np.uint8)
    layout = RowLayout.linear(1, page_bytes)
    completion = backend.gather_rows(binding, layout, layout, GatherPlan(0, np.zeros((1, 3), dtype=np.int64)),
                                     destination, 1)
    backend.release(lease)
    assert completion.terminal == 0, completion.status.name
    return destination


def fetch_and_poll(backend: NativeBackend, references, budget: int):
    """Pages the store does not hold are registered by the fetch hook first; a pending transfer is completed by it."""
    hints = backend.resolve([reference.key for reference in references])
    unknown = [reference for reference, hint in zip(references, hints)
               if hint.locality == Locality.MISSING or hint.content_version != reference.content_version]
    if unknown and backend.fetch is not None:
        backend.fetch(unknown)
    results = backend.prefetch(references, budget)
    waiting = [reference for reference, status in results if status == Status.PENDING]
    failed = [status for _, status in results if status not in (Status.OK, Status.PENDING)]
    if failed:
        return failed
    if waiting:
        backend.fetch(waiting)
    return backend.poll_prefetch(len(references)) if len(references) else []


def exercise(address, pages: int, page_bytes: int, budget: int, rounds: int, fault: bool,
             transport: str = "tcp", worker=None) -> dict:
    backend = NativeBackend(budget_bytes=budget, external_backing=transport == "datasystem")
    backend.defer_transfers(True)
    backend.fetch = fetch_hook(backend, transport, address, page_bytes, worker)
    report = {"pages": pages, "page_bytes": page_bytes, "local_budget_bytes": budget, "transport": transport}
    latencies = []
    statuses = []
    started = time.perf_counter()
    capacity = max(1, budget // page_bytes)
    for round_index in range(rounds):
        # Every page once per round, in waves that fit the local window; a wave's pages are read and
        # released before the next wave asks for its own, which lets the store evict them.
        order = np.random.default_rng(round_index).permutation(pages)
        for first in range(0, pages, capacity):
            wave = [ObjectRef(f"page-{index}", 1) for index in order[first:first + capacity]]
            begin = time.perf_counter()
            statuses.extend(fetch_and_poll(backend, wave, budget))
            for reference in wave:
                read_page(backend, reference.key, 1, page_bytes, budget)
            latencies.append((time.perf_counter() - begin) / len(wave))
    report["fetch_seconds"] = time.perf_counter() - started
    report["status_counts"] = {status.name: statuses.count(status) for status in set(statuses)}
    report["page_latency_us"] = {"p50": float(np.percentile(latencies, 50) * 1e6),
                                 "p99": float(np.percentile(latencies, 99) * 1e6)}
    sample = read_page(backend, "page-0", 1, page_bytes, budget)
    report["sample_bytes_equal"] = bool(np.array_equal(sample, np.frombuffer(page_content(0, 1, page_bytes), dtype=np.uint8)))
    report["local_bytes_within_budget"] = backend.local_bytes() <= budget
    if fault:
        report["missing_key_status"] = fetch_and_poll(backend, [ObjectRef("absent", 1)], budget)[0].name
        report["dropped_connection_status"] = fetch_and_poll(backend, [ObjectRef(DROP_KEY, 1)], budget)[0].name
    report["extent_generation"] = extent_generation(backend, page_bytes, budget)
    backend.close()
    return report


def extent_generation(backend: NativeBackend, page_bytes: int, budget: int) -> dict:
    """A page evicted under pressure comes back as a new extent; a version nobody published is refused."""
    first = read_page(backend, "page-1", 1, page_bytes, budget)
    status, lease = backend.acquire_read(ObjectRef("page-1", 1), 1)
    status, binding = backend.bind(lease, Access.READ)
    before = binding.extent_generation
    backend.release(lease)
    evicted = backend.evict("page-1").name
    restored = fetch_and_poll(backend, [ObjectRef("page-1", 1)], budget)[0].name
    status, lease = backend.acquire_read(ObjectRef("page-1", 1), 1)
    status, binding = backend.bind(lease, Access.READ)
    after = binding.extent_generation
    backend.release(lease)
    second = read_page(backend, "page-1", 1, page_bytes, budget)
    return {"evict_status": evicted, "restore_status": restored, "generation_before": before, "generation_after": after,
            "generation_advanced": after > before, "bytes_equal": bool(np.array_equal(first, second)),
            "unknown_version_status": fetch_and_poll(backend, [ObjectRef("page-1", 99)], budget)[0].name}


def failures_of(report: dict) -> int:
    generation = report["extent_generation"]
    failures = [not report["sample_bytes_equal"], not report["local_bytes_within_budget"],
                report["status_counts"].get("OK", 0) == 0, report.get("missing_key_status") != "NOT_FOUND",
                report.get("dropped_connection_status") == "OK", not generation["generation_advanced"],
                not generation["bytes_equal"], generation["unknown_version_status"] != "STALE"]
    return sum(bool(failure) for failure in failures)


def self_check() -> int:
    pages, page_bytes = 256, 37440
    server = PageServer(pages, page_bytes)
    port = server.serve()
    tcp = exercise(("127.0.0.1", port), pages, page_bytes, budget=page_bytes * 96, rounds=4, fault=True)
    worker = MemoryWorker({f"page-{index}": page_content(index, 1, page_bytes) for index in range(pages)})
    store = exercise(None, pages, page_bytes, budget=page_bytes * 96, rounds=4, fault=True,
                     transport="datasystem", worker=worker)
    report = {"tcp": tcp, "datasystem": store, "worker_reads": worker.reads}
    report["self_check"] = "remote pages"
    report["failures"] = failures_of(tcp) + failures_of(store)
    print(json.dumps(report, indent=2))
    return 1 if report["failures"] else 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--self-check", action="store_true")
    parser.add_argument("--role", choices=("server", "client", "seed"))
    parser.add_argument("--server", default="127.0.0.1:9376")
    parser.add_argument("--worker", help="host:port of the DataSystem worker, for the datasystem transport")
    parser.add_argument("--port", type=int, default=9376)
    parser.add_argument("--pages", type=int, default=4096)
    parser.add_argument("--page-bytes", type=int, default=37440)
    parser.add_argument("--budget-mib", type=int, default=256)
    parser.add_argument("--rounds", type=int, default=20)
    parser.add_argument("--transport", choices=("tcp", "urma", "datasystem"), default="tcp")
    args = parser.parse_args()
    if args.self_check:
        return self_check()
    if args.role == "seed":
        return seed(args.worker, args.pages, args.page_bytes)
    if args.role == "server":
        server = PageServer(args.pages, args.page_bytes)
        server.serve("0.0.0.0", args.port)
        print(f"serving {args.pages} pages of {args.page_bytes} bytes on port {args.port}", flush=True)
        threading.Event().wait()
        return 0
    if args.transport == "datasystem" and args.worker is None:
        parser.error("--transport datasystem needs --worker host:port")
    report = exercise(args.worker if args.transport == "datasystem" else args.server, args.pages, args.page_bytes,
                      args.budget_mib << 20, args.rounds, fault=True, transport=args.transport)
    print(json.dumps(report, indent=2))
    return 0 if report["status_counts"].get("OK", 0) else 1


if __name__ == "__main__":
    sys.exit(main())
