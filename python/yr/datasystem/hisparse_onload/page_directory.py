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

"""Which object holds a logical page. One implementation for every framework adapter.

A framework keeps its own page numbering: a host block in vLLM, a HiCache page in SGLang. The directory maps a logical
page of one layer to the object that currently holds its bytes, so a read never needs to know how pages are named
elsewhere. Rebinding a logical page is how a writer announces new bytes; readers see the previous object until then.
"""
from __future__ import annotations

from typing import Dict, Tuple

import numpy as np

from yr.datasystem.hisparse_onload.contract import Locality, ObjectRef


def shard_key(page_hash, shard: int) -> str:
    """Name of one layer shard of a page. `page_hash` is the chain hash the scheduler gave the page."""
    digest = page_hash.hex() if isinstance(page_hash, bytes) else str(page_hash)
    return f"{digest}.L{shard}"


class PageDirectory:
    def __init__(self) -> None:
        self.objects: Dict[int, Tuple[str, int]] = {}

    def bind(self, logical_page: int, key: str, version: int) -> None:
        """From now on this logical page holds the bytes of (`key`, `version`)."""
        self.objects[int(logical_page)] = (key, int(version))

    # The name readers used before writers shared this class.
    register = bind

    def unbind(self, logical_page: int) -> None:
        self.objects.pop(int(logical_page), None)

    def reference(self, logical_page: int) -> ObjectRef:
        key, version = self.objects[int(logical_page)]
        return ObjectRef(key, version)

    def __contains__(self, logical_page: object) -> bool:
        return int(logical_page) in self.objects

    def readable(self, backend, logical_pages: np.ndarray) -> np.ndarray:
        """Unique logical pages whose bound object is local right now."""
        unique = np.unique(logical_pages)
        unique = unique[unique >= 0]
        if unique.size == 0:
            return np.empty(0, dtype=np.int64)
        hints = backend.resolve([self.objects[int(page)][0] for page in unique])
        local = np.array([int(hint.locality) == int(Locality.LOCAL) for hint in hints], dtype=bool)
        return unique[local]
