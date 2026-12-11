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

"""Which DataSystem is in use, and which page-onload entry points it offers.

    python3 datasystem_baseline.py --self-check                 # no worker: compare two source trees
    python3 datasystem_baseline.py --source /path/to/checkout   # no worker: report one source tree
    python3 datasystem_baseline.py --worker 141.61.91.188:31501 # on the GPU host: versions, API, round trips

The test hosts run DataSystem at commit abbfde3b6 because the installed URMA library lacks the jetty symbols a
newer build needs. This script states, for any checkout or deployment, which of the interfaces the onload
design relies on are present, so integration code can adapt at run time instead of assuming one version.

The live probe writes to the worker it is given and deletes what it wrote: one page written and read back
through shared memory, one larger object written in place, and the same bytes moved from the device to the host
and back when a CUDA device is present.
"""
from __future__ import annotations

import argparse
import ast
import inspect
import json
import subprocess
import sys
from pathlib import Path

JETTY_SYMBOLS = ("urma_get_rjetty", "urma_put_rjetty", "urma_get_seg_ctx", "urma_put_seg_ctx")
# (feature, marker, path) on the C++ side; the Python side is read from the two client modules.
CPP_MARKERS = (
    ("device_host_memory_registration", "P2PRegisterHostMem", "src/datasystem/common/device"),
    ("transfer_engine_read_lease", "ReadLeaseTtlMs", "transfer_engine"),
    ("transfer_engine_data_plane", "IDataPlaneBackend", "transfer_engine/include"),
    ("client_shared_memory_registration", "cudaHostRegister", "src/datasystem/client"),
    ("cuda_rh2d_driver", "CudaRH2DDriver", "src/datasystem/common/os_transport_pipeline"),
    ("kv_events", "kv_event", "src/datasystem"),
)
# Entry points of the onload design that every supported version must offer.
REQUIRED = ("per_key_h2d_d2h", "zero_copy_read")
DIFFERENCES = ("multi_buffer_batch", "batch_is_exist", "remote_h2d_flag", "read_timeout_argument", "range_read")
PAGE_BYTES = 37440


def git_commit(source: Path) -> str:
    try:
        return subprocess.run(["git", "-C", str(source), "log", "-1", "--format=%h %ci"], capture_output=True,
                              text=True, check=True).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return "not a git checkout"


def methods(source: Path, module: str, owner: str) -> dict:
    """Method name -> argument names of the class that one client module exposes."""
    path = source / "python" / "yr" / "datasystem" / f"{module}.py"
    tree = ast.parse(path.read_text())
    node = next(node for node in tree.body if isinstance(node, ast.ClassDef) and node.name == owner)
    return {fn.name: [argument.arg for argument in fn.args.posonlyargs + fn.args.args]
            for fn in node.body if isinstance(fn, ast.FunctionDef)}


def python_surface(source: Path) -> dict:
    hetero = methods(source, "hetero_client", "HeteroClient")
    kv = methods(source, "kv_client", "KVClient")
    return {
        "multi_buffer_batch": {"mget_h2d_from_multi_buffers", "mset_d2h_from_multi_buffers"} <= hetero.keys(),
        "batch_is_exist": "batch_is_exist" in hetero,
        "remote_h2d_flag": "enable_remote_h2d" in hetero["__init__"],
        "per_key_h2d_d2h": {"mget_h2d", "mset_d2h"} <= hetero.keys(),
        "zero_copy_read": "get_read_only_buffers" in kv,
        "read_timeout_argument": "timeout_ms" in kv.get("get_read_only_buffers", []),
        "range_read": "read" in kv,
        "constructor_parameters": hetero["__init__"][1:],
    }


def cpp_surface(source: Path) -> dict:
    """A feature is True or False when its directory is present, and None when the tree does not hold it."""
    found = {}
    for feature, marker, relative in CPP_MARKERS:
        directory = source / relative
        sources = [path for path in directory.rglob("*") if path.suffix in (".h", ".hpp", ".cc", ".cpp")
                   and "test" not in path.parts] if directory.is_dir() else None
        found[feature] = None if sources is None else any(marker in path.read_text(errors="ignore") for path in sources)
    return found


def guidance(report: dict) -> list:
    if "python_surface" in report:
        return ["The Python client sources are unreadable; this report covers only the C++ tree."]
    notes = []
    if report.get("remote_h2d_flag"):
        notes.append("This version turns device-to-host transfers on with enable_remote_h2d in the constructor.")
    else:
        notes.append("This version has no enable_remote_h2d argument; do not pass it, the call would be refused.")
    if not report.get("multi_buffer_batch"):
        notes.append("No multi-buffer batch calls: issue one mget_h2d or mset_d2h per key.")
    if not report.get("batch_is_exist"):
        notes.append("No batch_is_exist: use exist for a list of keys.")
    if report.get("read_timeout_argument"):
        notes.append("get_read_only_buffers takes a timeout here; later versions dropped it, so leave it unset.")
    if report.get("range_read"):
        notes.append("KVClient.read reads a range of one object here; later versions removed it, so do not build on it.")
    if report["cpp"].get("kv_events") is False:
        notes.append("No KV events: page hashes come from the framework, not from the store.")
    return notes


def describe(source: Path) -> dict:
    report = {"source": str(source), "commit": git_commit(source)}
    try:
        report.update(python_surface(source))
    except (OSError, StopIteration, SyntaxError) as error:
        report["python_surface"] = f"unreadable: {error}"
    report["cpp"] = cpp_surface(source)
    report["guidance"] = guidance(report)
    return report


def urma_symbols() -> dict:
    libraries = sorted(Path("/usr/lib64").glob("liburma.so*")) or sorted(Path("/usr/lib").glob("liburma.so*"))
    if not libraries:
        return {"library": "not found"}
    exported = subprocess.run(["nm", "-D", "--defined-only", str(libraries[0])], capture_output=True, text=True).stdout
    return {"library": str(libraries[0]),
            "jetty_symbols": {symbol: symbol in exported for symbol in JETTY_SYMBOLS}}


def version(command: list) -> str:
    try:
        return subprocess.run(command, capture_output=True, text=True, timeout=20).stdout.strip().splitlines()[0]
    except (OSError, subprocess.SubprocessError, IndexError):
        return "not available"


def compare(view, expected: bytes) -> dict:
    return {"bytes": len(expected), "bytes_equal": view is not None and bytes(view) == expected}


def refused(result) -> bool:
    return isinstance(result, dict) and ("error" in result or result.get("bytes_equal") is False)


def attempt(step):
    """One round trip; a call the worker refuses is reported instead of ending the probe."""
    try:
        return step()
    except RuntimeError as error:
        return {"error": str(error)}


def live(worker: str, payload_mib: int) -> dict:
    host, port = worker.rsplit(":", 1)
    report = {"kernel": version(["uname", "-r"]),
              "gpu_driver": version(["nvidia-smi", "--query-gpu=driver_version", "--format=csv,noheader"]),
              "urma": urma_symbols()}

    from yr.datasystem import hetero_client, kv_client

    constructor = inspect.signature(hetero_client.HeteroClient.__init__).parameters
    options = {"enable_remote_h2d": True} if "enable_remote_h2d" in constructor else {}
    client = hetero_client.HeteroClient(host, int(port), **options)
    client.init()
    store = kv_client.KVClient(host, int(port))
    store.init()
    report["multi_buffer_batch"] = hasattr(client, "mget_h2d_from_multi_buffers")
    page = (bytes(range(256)) * 147)[:PAGE_BYTES]
    bulk = bytes(range(256)) * (payload_mib << 12)
    page_key, bulk_key, device_key = ("onload-baseline-" + name for name in ("page", "bulk", "device"))

    def read_back(key: str):
        buffer = store.get_read_only_buffers([key])[0]
        return None if buffer is None else buffer.immutable_data()

    def page_round_trip():
        store.set(page_key, page)
        return compare(read_back(page_key), page)

    def bulk_round_trip():
        buffers = store.mcreate([bulk_key], [len(bulk)])
        buffers[0].MutableData()[:] = bulk
        store.mset_buffer(buffers)
        return compare(read_back(bulk_key), bulk)

    def device_round_trip():
        try:
            import torch
        except ImportError:
            return "skipped: torch is not installed"
        if not torch.cuda.is_available():
            return "skipped: no CUDA device"
        payload = torch.arange(len(bulk), dtype=torch.uint8, device="cuda")
        target = torch.empty_like(payload)
        target.zero_()
        client.mset_d2h([device_key], [[hetero_client.Blob(payload.data_ptr(), payload.numel())]])
        client.mget_h2d([device_key], [[hetero_client.Blob(target.data_ptr(), target.numel())]], 60000)
        torch.cuda.synchronize()
        return {"bytes": payload.numel(), "bytes_equal": bool(torch.equal(payload, target))}

    for name, step in (("page_round_trip", page_round_trip), ("bulk_round_trip", bulk_round_trip),
                       ("block_round_trip", device_round_trip)):
        report[name] = attempt(step)
    report["cleanup"] = {"store": attempt(lambda: store.delete([page_key, bulk_key])),
                         "device": attempt(lambda: client.delete([device_key]))}
    return report


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--self-check", action="store_true")
    parser.add_argument("--source", type=Path, help="a DataSystem checkout to describe")
    parser.add_argument("--baseline", type=Path, default=Path.home() / "onload_ds_baseline",
                        help="the checkout of the deployed commit, for the comparison")
    parser.add_argument("--worker", help="host:port of a DataSystem worker for the live probe")
    parser.add_argument("--payload-mib", type=int, default=2)
    args = parser.parse_args()
    if args.worker:
        outcome = live(args.worker, args.payload_mib)
        print(json.dumps(outcome, indent=2))
        return int(any(refused(outcome[name]) for name in ("page_round_trip", "bulk_round_trip",
                                                          "block_round_trip")))
    latest = args.source or Path(__file__).resolve().parents[4]
    report = {"latest": describe(latest)}
    if args.self_check:
        if args.baseline.is_dir():
            report["deployed"] = describe(args.baseline)
            deployed, current = report["deployed"], report["latest"]
            report["differences"] = sorted(key for key in DIFFERENCES if deployed.get(key) != current.get(key))
            report["failures"] = sum(not tree.get(key) for tree in (deployed, current) for key in REQUIRED)
        else:
            report["deployed"] = "baseline checkout not present; only the latest tree was described"
            report["failures"] = sum(not report["latest"].get(key) for key in REQUIRED)
    print(json.dumps(report, indent=2))
    return 1 if report.get("failures") else 0


if __name__ == "__main__":
    sys.exit(main())
