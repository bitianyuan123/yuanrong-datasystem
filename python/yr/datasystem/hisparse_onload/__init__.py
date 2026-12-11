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

"""Onload client library: cross-module contract, native backend and reference operators."""
from yr.datasystem.hisparse_onload.contract import (
    Access, AckLevel, Binding, CommitReceipt, CommitState, Completion, GatherPlan, LocationHint, LogicalRef, Manifest,
    ManifestReceipt, ObjectRef, OnloadBackend, ReadLease, RowLayout, Segment, ShardRef, Status, Terminal,
    WriteIntent, WriteLease, WriteRange,
)

__all__ = [
    "Access", "AckLevel", "Binding", "CommitReceipt", "CommitState", "Completion", "GatherPlan", "LocationHint",
    "LogicalRef", "Manifest", "ManifestReceipt", "NativeBackend", "ObjectRef", "OnloadBackend", "ReadLease",
    "RowLayout", "Segment", "ShardRef", "Status", "Terminal", "WriteIntent", "WriteLease", "WriteRange", "digest_bytes",
]


def __getattr__(name):
    if name in ("NativeBackend", "digest_bytes"):
        from yr.datasystem.hisparse_onload.native_backend import NativeBackend, digest_bytes
        return {"NativeBackend": NativeBackend, "digest_bytes": digest_bytes}[name]
    if name == "reference_gather_rows":
        from yr.datasystem.hisparse_onload.reference_ops import reference_gather_rows
        return reference_gather_rows
    if name == "reference_write_blocks":
        from yr.datasystem.hisparse_onload.reference_ops import reference_write_blocks
        return reference_write_blocks
    raise AttributeError(name)
