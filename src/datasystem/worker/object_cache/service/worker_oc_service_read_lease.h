/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#ifndef DATASYSTEM_WORKER_OBJECT_CACHE_SERVICE_WORKER_OC_SERVICE_READ_LEASE_H
#define DATASYSTEM_WORKER_OBJECT_CACHE_SERVICE_WORKER_OC_SERVICE_READ_LEASE_H

#include "datasystem/protos/master_object.pb.h"
#include "datasystem/protos/worker_object.pb.h"
#include "datasystem/worker/object_cache/packed_read_lease.h"

namespace datasystem {
class ShmUnit;
namespace object_cache {
namespace packed {
using Snapshot = std::shared_ptr<const master::QueryMetaInfoPb>;

struct ReadGrant {
    Snapshot snapshot;
    std::string address;
    std::string token;
    uint64_t serial = 0;
    std::string epoch;
    UrmaRemoteAddrPb location;
    std::unique_ptr<DirectReadGrantPb> direct;
    std::shared_ptr<ShmUnit> pendingTarget;
    uint64_t charge = 0;
    ReadState state = ReadState::PENDING;
};

inline std::string ReadScope(const GetReqPb &req)
{
    if (req.packed_read_mode() == DIRECT_PREPARE || req.packed_read_mode() == DIRECT_RELEASE) {
        return req.client_id() + '\0' + req.direct_read_session();
    }
    return req.client_id();
}

struct ReadConsumer : ReadLedger<ReadGrant> {
    DirectSessions directSessions;
};

}  // namespace packed
}  // namespace object_cache
}  // namespace datasystem
#endif
