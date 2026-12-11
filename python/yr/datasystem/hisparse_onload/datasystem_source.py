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

"""Finished pages of a running DataSystem worker behind the fetch hook of the reference store.

The store keeps the working set of the process and the worker holds every finished page. A page the store
does not hold is read from the worker and lands in the window as the result of its own transfer, so nothing
stays in the process beyond the window: once evicted, the page is read again when it is next needed. A page
written here goes to the worker first and is published locally only once the worker holds it.

The calls follow the client of the DataSystem version deployed on the test hosts and run unchanged on later
ones: host and port by position, no timeout on reads, `exist` for a list of keys. A page smaller than the
limit of one `mset` value is written with `mset`; a larger one is written in place in the buffer the worker
creates.

Performance rules:
- one worker call per fetch batch and one per finished page;
- page bytes are read through the shared-memory view and handed to the store in that copy;
- a page read while it is registered is held until the transfer it belongs to completes, so the worker is
  read once per page;
- worker calls are serialized, because HiCache calls the fetch hook from more than one thread.
"""
from __future__ import annotations

import threading
from typing import Dict, Optional, Sequence, Tuple

import numpy as np

from yr.datasystem.hisparse_onload.contract import (
    AckLevel, Locality, Manifest, ObjectRef, ShardRef, Status,
)

EXIST_BATCH = 10000
MSET_VALUE_BYTES = 500 * 1024


class DataSystemSource:
    """The fetch hook of a page store, and the worker that holds the pages finished by any host."""

    def __init__(self, backend, client, page_bytes: int = 0):
        self.backend = backend
        self.client = client
        self.page_bytes = page_bytes
        self._lock = threading.Lock()
        self._held: Dict[Tuple[str, int], np.ndarray] = {}
        # A transfer started by the store stays pending until this source completes it with the worker's bytes.
        backend.defer_transfers(True)

    @classmethod
    def connect(cls, backend, host: str, port: int, page_bytes: int = 0) -> "DataSystemSource":
        """`host` is the bare IP of a worker; a host that carries its port does not connect."""
        from yr.datasystem.kv_client import KVClient

        client = KVClient(host, port)
        client.init()
        return cls(backend, client, page_bytes)

    def __call__(self, references: Sequence[ObjectRef]) -> None:
        """Registers the pages the store does not hold; completes the transfers of those it holds remotely."""
        wanted = {(reference.key, reference.content_version) for reference in references}
        with self._lock:
            for held in [key for key in self._held if key not in wanted]:
                self._held.pop(held)
            for reference in references:
                hint = self.backend.resolve([reference.key])[0]
                if hint.locality == Locality.MISSING or hint.content_version != reference.content_version:
                    self._register(reference)
                elif hint.locality != Locality.LOCAL:
                    self._complete(reference)

    def published(self, keys: Sequence[str]) -> list:
        """Which pages the worker holds, in the order of `keys`."""
        keys = list(keys)
        flags = []
        with self._lock:
            for first in range(0, len(keys), EXIST_BATCH):
                try:
                    flags.extend(bool(flag) for flag in self.client.exist(keys[first:first + EXIST_BATCH]))
                except RuntimeError:
                    flags.extend([False] * len(keys[first:first + EXIST_BATCH]))
        return flags

    def write(self, key: str, payload: np.ndarray) -> bool:
        """Hands a finished page to the worker. True once the worker holds it."""
        data = np.ascontiguousarray(payload, dtype=np.uint8)
        with self._lock:
            try:
                if data.nbytes < MSET_VALUE_BYTES:
                    return not self.client.mset([key], [data.tobytes()])
                buffers = self.client.mcreate([key], [data.nbytes])
                buffers[0].MutableData()[:] = data
                self.client.mset_buffer(buffers)
                return True
            except RuntimeError:
                return False

    def _read(self, key: str) -> Optional[np.ndarray]:
        """The page as the worker holds it, or None when the worker cannot serve it."""
        try:
            buffer = self.client.get_read_only_buffers([key])[0]
            if buffer is None:
                return None
            payload = np.frombuffer(buffer.immutable_data(), dtype=np.uint8)
        except RuntimeError:
            return None
        return None if self.page_bytes and payload.size != self.page_bytes else payload

    def _register(self, reference: ObjectRef) -> None:
        """Declares the page at its remote backing and publishes it; the bytes are held for its transfer."""
        hint = self.backend.resolve([reference.key])[0]
        if hint.locality != Locality.MISSING:
            # Page keys are content addresses: the store never trades the version it holds for another one.
            self.backend.finish_transfer(reference.key, reference.content_version, False)
            return
        payload = self._read(reference.key)
        if payload is None:
            self.backend.finish_transfer(reference.key, reference.content_version, False)
            return
        if self.backend.declare_remote(reference.key, reference.content_version, payload.size) != Status.OK:
            return
        self._held[(reference.key, reference.content_version)] = payload
        self.backend.publish_manifest(
            Manifest(reference.key, "remote", 0, (ShardRef(reference.key, reference.content_version, payload.size, 0),)),
            AckLevel.OWNER)

    def _complete(self, reference: ObjectRef) -> None:
        """Ends the transfer the store started for this page with the bytes the worker holds."""
        held = self._held.pop((reference.key, reference.content_version), None)
        payload = self._read(reference.key) if held is None else held
        if payload is None:
            self.backend.finish_transfer(reference.key, reference.content_version, False)
        else:
            self.backend.complete_transfer(reference.key, reference.content_version, payload)
