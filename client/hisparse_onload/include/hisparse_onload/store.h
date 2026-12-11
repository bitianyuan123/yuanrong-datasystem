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

/**
 * Description: Executable reference of the pooled KV protocol: versions, two levels of references, the write
 * protocol, conditional manifest publication, bounded materialisation and restart recovery.
 */
#ifndef DATASYSTEM_CLIENT_HISPARSE_ONLOAD_INCLUDE_HISPARSE_ONLOAD_STORE_H
#define DATASYSTEM_CLIENT_HISPARSE_ONLOAD_INCLUDE_HISPARSE_ONLOAD_STORE_H

#include <cstdint>
#include <functional>
#include <map>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

#include "hisparse_onload/status.h"
#include "hisparse_onload/transfer.h"

namespace datasystem {
namespace hisparse_onload {
enum class Locality : int32_t {
    K_LOCAL = 0,
    K_REMOTE = 1,
    K_NEEDS_RESTORE = 2,
    K_MISSING = 3,
};

enum class AckLevel : int32_t {
    K_OWNER = 0,
    K_DURABLE = 1,
};

enum class CommitState : int32_t {
    K_COMMITTED = 0,
    K_ABORTED = 1,
    K_PENDING = 2,
};

struct ObjectRef {
    std::string key;
    int64_t contentVersion = -1;
};

struct LocationHint {
    std::string key;
    int64_t contentVersion = -1;
    Locality locality = Locality::K_MISSING;
    int64_t size = 0;
    int64_t manifestVersion = -1;
};

struct ReadLease {
    uint64_t leaseId = 0;
    std::string key;
    int64_t contentVersion = -1;
    int64_t extentGeneration = 0;
    int64_t offset = 0;
    int64_t length = 0;
};

struct WriteIntent {
    std::string objectKey;
    std::string pageKey;
    std::string shard;
    int64_t size = 0;
    bool shared = false;
    int64_t requestEpoch = 0;
    int64_t branchEpoch = 0;
};

struct WriteLease {
    uint64_t opId = 0;
    std::string objectKey;
    int64_t offset = 0;
    int64_t length = 0;
    int64_t extentGeneration = 0;
};

struct CommitReceipt {
    uint64_t opId = 0;
    std::string key;
    int64_t contentVersion = -1;
    int64_t validBytes = 0;
    AckLevel ack = AckLevel::K_OWNER;
    CommitState state = CommitState::K_PENDING;
};

struct ShardRef {
    std::string key;
    int64_t contentVersion = -1;
    int64_t length = 0;
    uint64_t digest = 0;
};

struct Manifest {
    std::string pageKey;
    std::string compatibilityId;
    int64_t validTokens = 0;
    std::vector<ShardRef> shards;
};

struct ManifestReceipt {
    std::string pageKey;
    int64_t manifestVersion = -1;
    AckLevel ack = AckLevel::K_OWNER;
    CommitState state = CommitState::K_PENDING;
};

struct LogicalRef {
    std::string pageKey;
    int64_t manifestVersion = -1;
    uint64_t requestEpoch = 0;
};

struct PrefetchItem {
    std::string key;
    int64_t contentVersion = -1;
    Status status;
};

uint64_t DigestBytes(const uint8_t *bytes, int64_t length);

class Store {
public:
    struct Options {
        int64_t localBudgetBytes = 1LL << 30;
        bool durableBackend = true;
        // Finished pages live in a backing outside this process: no copy of them is kept here, and a transfer
        // is completed with bytes read from that backing.
        bool externalBacking = false;
    };

    // Returns K_OK with the bytes, K_PENDING to complete later through FinishTransfer, or an error.
    using TransferHook = std::function<Status(const std::string &key, int64_t version, std::vector<uint8_t> *bytes)>;

    explicit Store(Options options);
    ~Store() = default;
    Store(const Store &) = delete;
    Store &operator=(const Store &) = delete;

    Status Resolve(const std::vector<std::string> &keys, std::vector<LocationHint> *hints);
    Status Prefetch(const std::vector<ObjectRef> &refs, int64_t byteBudget, uint64_t *ticket,
                    std::vector<PrefetchItem> *items);
    Status PollPrefetch(uint64_t ticket, std::vector<PrefetchItem> *items);
    Status CancelPrefetch(uint64_t ticket);

    Status AcquireRead(const ObjectRef &ref, int64_t offset, int64_t length, ReadLease *lease);
    Status Release(const ReadLease &lease);
    Status Retain(const std::string &pageKey, int64_t manifestVersion, uint64_t requestEpoch, LogicalRef *ref);
    Status DropLogicalRef(const LogicalRef &ref);

    Status BeginWrite(const WriteIntent &intent, WriteLease *lease);
    uint8_t *WriteBuffer(const WriteLease &lease);
    // Staging bytes of a pending write; the pointer is valid until Commit or Abort.
    Status WriteRegion(uint64_t opId, uint8_t **data, int64_t *length);
    Status Commit(const WriteLease &lease, int64_t validBytes, uint64_t digest, AckLevel ack, CommitReceipt *receipt);
    Status Abort(const WriteLease &lease);
    Status QueryCommit(uint64_t opId, CommitReceipt *receipt);
    Status PublishManifest(const Manifest &manifest, AckLevel ack, ManifestReceipt *receipt);

    Status Expire(const std::string &key, int64_t ttlNs);
    Status Evict(const std::string &key);
    Status Spill(const std::string &key);
    Status SetRemoteCopy(const std::string &key, int64_t contentVersion, const std::vector<uint8_t> &bytes);
    // The backing outside this process holds (`key`, `contentVersion`). Nothing is kept here for it beyond the
    // local window, so the object can be evicted and is fetched again when it is needed.
    Status DeclareRemote(const std::string &key, int64_t contentVersion, int64_t size);
    // Completes a pending transfer with `length` bytes read from the backing outside this process.
    Status CompleteTransfer(const std::string &key, int64_t contentVersion, const uint8_t *bytes, int64_t length);
    void SetTransferHook(TransferHook hook);
    void ResetTransferHook();
    Status FinishTransfer(const std::string &key, int64_t contentVersion, bool ok);
    void Restart();

    int64_t LocalBytesUsed() const;
    int64_t Generation() const;
    Locality LocalityOf(const std::string &key) const;
    // The page points into the leased object; it stays valid until the lease is released.
    Status ReadBinding(const ReadLease &lease, BoundPage *page, Binding *binding);
    // Bytes a read lease covers; the pointer is valid until the lease is released.
    Status ReadRegion(uint64_t leaseId, const uint8_t **data, int64_t *length);

private:
    struct Object {
        std::string key;
        int64_t version = -1;
        std::vector<uint8_t> bytes;
        int64_t size = 0;
        Locality locality = Locality::K_MISSING;
        bool durable = false;
        bool remote = false;
        uint64_t digest = 0;
        int64_t expireAtNs = 0;
        int64_t extentGeneration = 0;
        int32_t leases = 0;
        int32_t manifestRefs = 0;
    };

    struct Copy {
        int64_t version = -1;
        std::vector<uint8_t> bytes;
        uint64_t digest = 0;
    };

    struct ManifestState {
        Manifest manifest;
        std::string fingerprint;
        int64_t version = -1;
        AckLevel ack = AckLevel::K_OWNER;
        bool durable = false;
        int32_t logicalRefs = 0;
    };

    struct WriteOp {
        WriteIntent intent;
        std::vector<uint8_t> staging;
        int64_t extentGeneration = 0;
        uint64_t digest = 0;
        CommitState state = CommitState::K_PENDING;
        CommitReceipt receipt;
        bool durableRecord = false;
    };

    struct Ticket {
        std::vector<std::string> keys;
        std::vector<int64_t> versions;
        std::vector<int32_t> status;
    };

    using InFlightKey = std::pair<std::string, int64_t>;
    struct InFlight {
        std::vector<std::pair<uint64_t, size_t>> subscribers;
        int64_t bytes = 0;
        bool started = false;
    };

    Status SettleInFlightLocked(const InFlightKey &key, Status status, std::vector<uint8_t> &&bytes);

    bool Recoverable(const Object &object) const;
    bool Evictable(const Object &object) const;
    void InstallDefaultHook();
    void FreeBytes(int64_t bytes);
    Status ReserveBytes(int64_t bytes, bool evict);
    Status CompleteInFlight(const InFlightKey &key, bool ok);
    void ApplyTicketResult(uint64_t ticket, size_t index, Status status);

    Options options_;
    mutable std::mutex mutex_;
    std::unordered_map<std::string, Object> objects_;
    std::unordered_map<std::string, ManifestState> manifests_;
    std::unordered_map<uint64_t, WriteOp> writes_;
    std::unordered_map<uint64_t, Ticket> tickets_;
    std::map<InFlightKey, InFlight> inFlight_;
    std::unordered_map<uint64_t, ReadLease> leases_;
    std::map<std::string, Copy> remote_;
    std::map<std::string, Copy> spilled_;
    std::map<std::string, Copy> durable_;
    std::map<std::string, ManifestState> durableManifests_;
    TransferHook hook_;
    int64_t localBytes_ = 0;
    int64_t generation_ = 1;
    uint64_t nextOpId_ = 1;
    uint64_t nextLeaseId_ = 1;
    uint64_t nextTicketId_ = 1;
};
}  // namespace hisparse_onload
}  // namespace datasystem

#endif  // DATASYSTEM_CLIENT_HISPARSE_ONLOAD_INCLUDE_HISPARSE_ONLOAD_STORE_H
