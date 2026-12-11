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

#include "harness.h"

#include <atomic>
#include <memory>
#include <thread>
#include <vector>

#include "hisparse_onload/store.h"

namespace {
using datasystem::hisparse_onload::AckLevel;
using datasystem::hisparse_onload::Binding;
using datasystem::hisparse_onload::BoundPage;
using datasystem::hisparse_onload::CommitReceipt;
using datasystem::hisparse_onload::CommitState;
using datasystem::hisparse_onload::LocationHint;
using datasystem::hisparse_onload::Locality;
using datasystem::hisparse_onload::LogicalRef;
using datasystem::hisparse_onload::Manifest;
using datasystem::hisparse_onload::ManifestReceipt;
using datasystem::hisparse_onload::ObjectRef;
using datasystem::hisparse_onload::PrefetchItem;
using datasystem::hisparse_onload::ReadLease;
using datasystem::hisparse_onload::ShardRef;
using datasystem::hisparse_onload::Status;
using datasystem::hisparse_onload::StatusCode;
using datasystem::hisparse_onload::Store;
using datasystem::hisparse_onload::WriteIntent;
using datasystem::hisparse_onload::WriteLease;

constexpr int64_t PAGE_BYTES = 60;
constexpr int64_t WINDOW_BYTES = 150;
constexpr int64_t ONE_NANOSECOND = 1;
constexpr int64_t LONG_TTL = 3600LL * 1000 * 1000 * 1000;

std::unique_ptr<Store> OpenStore(int64_t budget = WINDOW_BYTES, bool durable = true)
{
    Store::Options options;
    options.localBudgetBytes = budget;
    options.durableBackend = durable;
    return std::make_unique<Store>(options);
}

CommitReceipt PutObject(Store &store, const std::string &key, bool shared, int64_t size = PAGE_BYTES,
                        AckLevel ack = AckLevel::K_OWNER)
{
    const WriteIntent intent{ key, key, "kv", size, shared, 1, 0 };
    WriteLease lease;
    EXPECT_TRUE(store.BeginWrite(intent, &lease).IsOk());
    uint8_t *buffer = store.WriteBuffer(lease);
    EXPECT_TRUE(buffer != nullptr);
    CommitReceipt receipt;
    if (buffer == nullptr) {
        return receipt;
    }
    for (int64_t i = 0; i < size; ++i) {
        buffer[i] = static_cast<uint8_t>(i);
    }
    EXPECT_TRUE(store.Commit(lease, size, 0, ack, &receipt).IsOk());
    return receipt;
}

Manifest PageOf(const std::string &key, int64_t version)
{
    ShardRef shard{ key, version, PAGE_BYTES, 0 };
    return Manifest{ key, "model-a", 64, std::vector<ShardRef>{ shard } };
}

std::vector<PrefetchItem> PrefetchAll(Store &store, const std::string &key, int64_t version, int64_t budget)
{
    uint64_t ticket = 0;
    std::vector<PrefetchItem> items;
    EXPECT_TRUE(store.Prefetch(std::vector<ObjectRef>{ ObjectRef{ key, version } }, budget, &ticket, &items).IsOk());
    return items;
}
}  // namespace

TEST(Store, WriteCommitAndConditionalPublish)
{
    std::unique_ptr<Store> store = OpenStore(1 << 20);
    const CommitReceipt receipt = PutObject(*store, "page.kv", true);
    EXPECT_EQ(receipt.state, CommitState::K_COMMITTED);
    EXPECT_EQ(receipt.contentVersion, 1);
    std::vector<LocationHint> hints;
    EXPECT_TRUE(store->Resolve(std::vector<std::string>{ "page.kv", "absent" }, &hints).IsOk());
    EXPECT_EQ(hints[0].locality, Locality::K_LOCAL);
    EXPECT_EQ(hints[0].manifestVersion, -1);
    EXPECT_EQ(hints[1].locality, Locality::K_MISSING);

    ManifestReceipt published;
    EXPECT_TRUE(store->PublishManifest(PageOf("page.kv", 1), AckLevel::K_DURABLE, &published).IsOk());
    EXPECT_EQ(published.manifestVersion, 1);
    EXPECT_EQ(published.ack, AckLevel::K_OWNER);
    ManifestReceipt again;
    EXPECT_TRUE(store->PublishManifest(PageOf("page.kv", 1), AckLevel::K_DURABLE, &again).IsOk());
    EXPECT_EQ(again.manifestVersion, published.manifestVersion);
    EXPECT_TRUE(store->PublishManifest(PageOf("page.kv", 2), AckLevel::K_DURABLE, &again).Is(StatusCode::K_STALE));
    ShardRef wrong{ "page.kv", 1, PAGE_BYTES, 7 };
    EXPECT_TRUE(store->PublishManifest(Manifest{ "page.kv", "model-a", 64, std::vector<ShardRef>{ wrong } },
                                        AckLevel::K_DURABLE, &again)
                    .Is(StatusCode::K_CORRUPT));
    EXPECT_TRUE(store->Resolve(std::vector<std::string>{ "page.kv" }, &hints).IsOk());
    EXPECT_EQ(hints[0].manifestVersion, published.manifestVersion);
}

TEST(Store, CommitIsIdempotentPerOperation)
{
    std::unique_ptr<Store> store = OpenStore(1 << 20);
    const WriteIntent intent{ "page.kv", "page.kv", "kv", PAGE_BYTES, false, 1, 0 };
    WriteLease lease;
    EXPECT_TRUE(store->BeginWrite(intent, &lease).IsOk());
    CommitReceipt first;
    EXPECT_TRUE(store->Commit(lease, PAGE_BYTES, 0, AckLevel::K_OWNER, &first).IsOk());
    CommitReceipt retry;
    EXPECT_TRUE(store->Commit(lease, PAGE_BYTES, 0, AckLevel::K_OWNER, &retry).IsOk());
    EXPECT_EQ(retry.contentVersion, first.contentVersion);
    EXPECT_TRUE(store->Commit(lease, PAGE_BYTES, 5, AckLevel::K_OWNER, &retry).Is(StatusCode::K_CONFLICT));
    CommitReceipt queried;
    EXPECT_TRUE(store->QueryCommit(lease.opId, &queried).IsOk());
    EXPECT_EQ(queried.state, CommitState::K_COMMITTED);
    EXPECT_TRUE(store->QueryCommit(lease.opId + 1, &queried).Is(StatusCode::K_UNKNOWN_COMMIT));
    EXPECT_TRUE(store->Abort(lease).Is(StatusCode::K_CONFLICT));

    WriteLease second;
    EXPECT_TRUE(store->BeginWrite(WriteIntent{ "page.kv", "page.kv", "kv", PAGE_BYTES, false, 1, 1 }, &second).IsOk());
    EXPECT_TRUE(store->Abort(second).IsOk());
    EXPECT_TRUE(store->Commit(second, PAGE_BYTES, 0, AckLevel::K_OWNER, &queried).Is(StatusCode::K_CANCELLED));
    EXPECT_TRUE(store->QueryCommit(second.opId, &queried).IsOk());
    EXPECT_EQ(queried.state, CommitState::K_ABORTED);
    WriteLease third;
    EXPECT_TRUE(store->BeginWrite(WriteIntent{ "page.kv", "page.kv", "kv", PAGE_BYTES, false, 1, 1 }, &third).IsOk());
    EXPECT_TRUE(store->Commit(third, PAGE_BYTES + 1, 0, AckLevel::K_OWNER, &queried)
                    .Is(StatusCode::K_INVALID_ARGUMENT));
    EXPECT_TRUE(store->Commit(third, PAGE_BYTES, 9, AckLevel::K_OWNER, &queried).Is(StatusCode::K_CORRUPT));
}

TEST(Store, ReadLeasePinsTheExtentUntilReleased)
{
    std::unique_ptr<Store> store = OpenStore();
    PutObject(*store, "page.kv", true);
    ReadLease lease;
    EXPECT_TRUE(store->AcquireRead(ObjectRef{ "page.kv", 1 }, 0, 0, &lease).IsOk());
    EXPECT_EQ(lease.length, PAGE_BYTES);
    EXPECT_TRUE(store->Evict("page.kv").Is(StatusCode::K_NO_CAPACITY));
    EXPECT_TRUE(store->Release(lease).IsOk());
    EXPECT_TRUE(store->Release(lease).IsOk());
    EXPECT_TRUE(store->Evict("page.kv").IsOk());
    EXPECT_EQ(store->LocalityOf("page.kv"), Locality::K_REMOTE);
    EXPECT_TRUE(store->AcquireRead(ObjectRef{ "page.kv", 1 }, 0, 0, &lease).Is(StatusCode::K_PENDING));

    const std::vector<PrefetchItem> items = PrefetchAll(*store, "page.kv", 1, PAGE_BYTES);
    EXPECT_TRUE(items[0].status.IsOk());
    EXPECT_EQ(store->LocalityOf("page.kv"), Locality::K_LOCAL);
    BoundPage page;
    Binding binding;
    EXPECT_TRUE(store->ReadBinding(lease, &page, &binding).Is(StatusCode::K_STALE));
    EXPECT_TRUE(store->AcquireRead(ObjectRef{ "page.kv", 1 }, 0, 0, &lease).IsOk());
    EXPECT_TRUE(store->ReadBinding(lease, &page, &binding).IsOk());
    EXPECT_EQ(page.length, PAGE_BYTES);
    EXPECT_EQ(page.base[7], 7);
    EXPECT_TRUE(store->AcquireRead(ObjectRef{ "page.kv", 1 }, 0, PAGE_BYTES + 1, &lease)
                    .Is(StatusCode::K_INVALID_ARGUMENT));
    EXPECT_TRUE(store->AcquireRead(ObjectRef{ "page.kv", 2 }, 0, 0, &lease).Is(StatusCode::K_STALE));
}

TEST(Store, WindowBudgetEvictsOnlyUnleasedObjects)
{
    std::unique_ptr<Store> store = OpenStore();
    PutObject(*store, "a", true);
    PutObject(*store, "b", true);
    EXPECT_EQ(store->LocalBytesUsed(), 2 * PAGE_BYTES);
    ReadLease lease;
    EXPECT_TRUE(store->AcquireRead(ObjectRef{ "b", 1 }, 0, 0, &lease).IsOk());
    PutObject(*store, "c", true);
    EXPECT_TRUE(store->LocalBytesUsed() <= WINDOW_BYTES);
    EXPECT_EQ(store->LocalityOf("b"), Locality::K_LOCAL);
    EXPECT_EQ(store->LocalityOf("a"), Locality::K_REMOTE);
    EXPECT_TRUE(store->Release(lease).IsOk());
}

TEST(Store, LogicalReferenceProtectsThePrefix)
{
    std::unique_ptr<Store> store = OpenStore();
    PutObject(*store, "page.kv", false);
    ManifestReceipt published;
    EXPECT_TRUE(store->PublishManifest(PageOf("page.kv", 1), AckLevel::K_OWNER, &published).IsOk());
    EXPECT_TRUE(store->Evict("page.kv").Is(StatusCode::K_NO_CAPACITY));
    LogicalRef logical;
    EXPECT_TRUE(store->Retain("page.kv", published.manifestVersion, 7, &logical).IsOk());
    EXPECT_TRUE(store->Retain("page.kv", published.manifestVersion + 1, 7, &logical).Is(StatusCode::K_NOT_FOUND));
    EXPECT_TRUE(store->DropLogicalRef(logical).IsOk());
    EXPECT_TRUE(store->DropLogicalRef(logical).IsOk());
    EXPECT_TRUE(store->Evict("page.kv").Is(StatusCode::K_NO_CAPACITY));
    EXPECT_TRUE(store->Expire("page.kv", LONG_TTL).IsOk());
    EXPECT_TRUE(store->Evict("page.kv").Is(StatusCode::K_NO_CAPACITY));
    EXPECT_TRUE(store->Expire("page.kv", ONE_NANOSECOND).IsOk());
    EXPECT_TRUE(store->Evict("page.kv").Is(StatusCode::K_NO_CAPACITY));
    PutObject(*store, "loose", false);
    EXPECT_TRUE(store->Evict("loose").Is(StatusCode::K_NO_CAPACITY));
    EXPECT_TRUE(store->Expire("loose", ONE_NANOSECOND).IsOk());
    EXPECT_TRUE(store->Evict("loose").IsOk());
    EXPECT_EQ(store->LocalityOf("loose"), Locality::K_MISSING);
}

TEST(Store, PrivatePageIsOverwrittenOnlyWhileUnpublished)
{
    std::unique_ptr<Store> store = OpenStore(1 << 20);
    EXPECT_EQ(PutObject(*store, "tail", false).contentVersion, 1);
    EXPECT_EQ(PutObject(*store, "tail", false).contentVersion, 2);
    ManifestReceipt receipt;
    EXPECT_TRUE(store->PublishManifest(PageOf("tail", 2), AckLevel::K_OWNER, &receipt).IsOk());
    WriteLease blocked;
    EXPECT_TRUE(store->BeginWrite(WriteIntent{ "tail", "tail", "kv", PAGE_BYTES, false, 1, 2 }, &blocked).IsOk());
    CommitReceipt rejected;
    EXPECT_TRUE(store->Commit(blocked, PAGE_BYTES, 0, AckLevel::K_OWNER, &rejected).Is(StatusCode::K_CONFLICT));
    EXPECT_TRUE(store->Abort(blocked).IsOk());
    std::vector<LocationHint> hints;
    EXPECT_TRUE(store->Resolve(std::vector<std::string>{ "tail" }, &hints).IsOk());
    EXPECT_EQ(hints[0].contentVersion, 2);
}

TEST(Store, PrefetchMergesSubscribersAndCancellationKeepsThePageUnreadable)
{
    std::unique_ptr<Store> store = OpenStore(1 << 20);
    PutObject(*store, "page.kv", true);
    PutObject(*store, "other", true);
    EXPECT_TRUE(store->Evict("page.kv").IsOk());
    EXPECT_TRUE(store->Evict("other").IsOk());
    std::atomic<int> transfers{ 0 };
    store->SetTransferHook([&transfers](const std::string &, int64_t, std::vector<uint8_t> *) {
        ++transfers;
        return Status(StatusCode::K_PENDING);
    });
    uint64_t first = 0;
    uint64_t second = 0;
    std::vector<PrefetchItem> items;
    const std::vector<ObjectRef> refs{ ObjectRef{ "page.kv", 1 } };
    EXPECT_TRUE(store->Prefetch(refs, PAGE_BYTES, &first, &items).IsOk());
    EXPECT_TRUE(items[0].status.Is(StatusCode::K_PENDING));
    EXPECT_TRUE(store->Prefetch(refs, PAGE_BYTES, &second, &items).IsOk());
    EXPECT_EQ(transfers.load(), 1);
    EXPECT_TRUE(store->Prefetch(std::vector<ObjectRef>{ ObjectRef{ "other", 1 } }, PAGE_BYTES / 2, &second, &items).IsOk());
    EXPECT_TRUE(items[0].status.Is(StatusCode::K_NO_CAPACITY));
    EXPECT_EQ(store->LocalityOf("other"), Locality::K_REMOTE);
    EXPECT_TRUE(store->FinishTransfer("page.kv", 1, true).IsOk());
    EXPECT_TRUE(store->PollPrefetch(first, &items).IsOk());
    EXPECT_TRUE(items[0].status.IsOk());
    EXPECT_EQ(store->LocalityOf("page.kv"), Locality::K_LOCAL);

    EXPECT_TRUE(store->Evict("page.kv").IsOk());
    EXPECT_TRUE(store->Prefetch(refs, PAGE_BYTES, &second, &items).IsOk());
    EXPECT_TRUE(store->CancelPrefetch(second).IsOk());
    EXPECT_TRUE(store->PollPrefetch(second, &items).Is(StatusCode::K_NOT_FOUND));
    EXPECT_TRUE(store->FinishTransfer("page.kv", 1, true).IsOk());
    EXPECT_EQ(store->LocalityOf("page.kv"), Locality::K_REMOTE);
    EXPECT_EQ(store->LocalBytesUsed(), 0);
    EXPECT_TRUE(store->Prefetch(std::vector<ObjectRef>{ ObjectRef{ "absent", -1 } }, PAGE_BYTES, &second, &items).IsOk());
    EXPECT_TRUE(items[0].status.Is(StatusCode::K_NOT_FOUND));
    EXPECT_TRUE(store->Prefetch(std::vector<ObjectRef>{ ObjectRef{ "page.kv", 9 } }, PAGE_BYTES, &second, &items).IsOk());
    EXPECT_TRUE(items[0].status.Is(StatusCode::K_STALE));
}

TEST(Store, ExternalBackingCompletesTransfersWithTheGivenBytesAndKeepsOnlyTheWindow)
{
    Store::Options options;
    options.localBudgetBytes = WINDOW_BYTES;
    options.externalBacking = true;
    Store store(options);
    std::atomic<int> transfers{ 0 };
    store.SetTransferHook([&transfers](const std::string &, int64_t, std::vector<uint8_t> *) {
        ++transfers;
        return Status(StatusCode::K_PENDING);
    });
    EXPECT_TRUE(store.DeclareRemote("page.kv", -1, PAGE_BYTES).Is(StatusCode::K_INVALID_ARGUMENT));
    EXPECT_TRUE(store.DeclareRemote("page.kv", 1, PAGE_BYTES).IsOk());
    EXPECT_EQ(store.LocalityOf("page.kv"), Locality::K_REMOTE);

    uint64_t ticket = 0;
    std::vector<PrefetchItem> items;
    const std::vector<ObjectRef> refs{ ObjectRef{ "page.kv", 1 } };
    EXPECT_TRUE(store.Prefetch(refs, PAGE_BYTES, &ticket, &items).IsOk());
    EXPECT_TRUE(items[0].status.Is(StatusCode::K_PENDING));
    EXPECT_TRUE(store.CompleteTransfer("page.kv", 1, nullptr, PAGE_BYTES).Is(StatusCode::K_CORRUPT));
    EXPECT_TRUE(store.PollPrefetch(ticket, &items).IsOk());
    EXPECT_TRUE(items[0].status.Is(StatusCode::K_CORRUPT));
    EXPECT_TRUE(store.CompleteTransfer("page.kv", 1, nullptr, 0).Is(StatusCode::K_NOT_FOUND));
    EXPECT_EQ(store.LocalBytesUsed(), 0);

    std::vector<uint8_t> bytes(PAGE_BYTES);
    for (int64_t i = 0; i < PAGE_BYTES; ++i) {
        bytes[static_cast<size_t>(i)] = static_cast<uint8_t>(PAGE_BYTES - i);
    }
    EXPECT_TRUE(store.Prefetch(refs, PAGE_BYTES, &ticket, &items).IsOk());
    EXPECT_TRUE(store.CompleteTransfer("page.kv", 1, bytes.data(), PAGE_BYTES - 1).Is(StatusCode::K_CORRUPT));
    EXPECT_TRUE(store.Prefetch(refs, PAGE_BYTES, &ticket, &items).IsOk());
    EXPECT_TRUE(store.CompleteTransfer("page.kv", 1, bytes.data(), PAGE_BYTES).IsOk());
    EXPECT_TRUE(store.PollPrefetch(ticket, &items).IsOk());
    EXPECT_TRUE(items[0].status.IsOk());
    ReadLease lease;
    EXPECT_TRUE(store.AcquireRead(ObjectRef{ "page.kv", 1 }, 0, 0, &lease).IsOk());
    BoundPage page;
    Binding binding;
    EXPECT_TRUE(store.ReadBinding(lease, &page, &binding).IsOk());
    EXPECT_EQ(page.base[3], bytes[3]);
    EXPECT_TRUE(store.Release(lease).IsOk());
    EXPECT_EQ(store.LocalBytesUsed(), PAGE_BYTES);
    EXPECT_EQ(transfers.load(), 3);

    // Nothing is kept beyond the window: once evicted, the store alone cannot bring the page back.
    EXPECT_TRUE(store.Evict("page.kv").IsOk());
    EXPECT_EQ(store.LocalBytesUsed(), 0);
    store.ResetTransferHook();
    EXPECT_TRUE(PrefetchAll(store, "page.kv", 1, PAGE_BYTES)[0].status.Is(StatusCode::K_NOT_FOUND));
    EXPECT_TRUE(store.DeclareRemote("page.kv", 2, PAGE_BYTES).Is(StatusCode::K_STALE));
}

TEST(Store, ExternalBackingHoldsThePagesWrittenHere)
{
    Store::Options options;
    options.localBudgetBytes = 1 << 20;
    options.externalBacking = true;
    Store store(options);
    const CommitReceipt receipt = PutObject(store, "shared", true, PAGE_BYTES, AckLevel::K_DURABLE);
    EXPECT_EQ(receipt.ack, AckLevel::K_OWNER);
    EXPECT_TRUE(store.Evict("shared").IsOk());
    EXPECT_TRUE(PrefetchAll(store, "shared", 1, PAGE_BYTES)[0].status.Is(StatusCode::K_NOT_FOUND));

    PutObject(store, "private", false);
    EXPECT_TRUE(store.Evict("private").Is(StatusCode::K_NO_CAPACITY));
    EXPECT_TRUE(store.DeclareRemote("private", 1, PAGE_BYTES).IsOk());
    EXPECT_TRUE(store.Evict("private").IsOk());
    EXPECT_EQ(store.LocalityOf("private"), Locality::K_REMOTE);
}

TEST(Store, RestartKeepsDurableStateAndInvalidatesOldBindings)
{
    std::unique_ptr<Store> store = OpenStore(1 << 20);
    const CommitReceipt durablePage = PutObject(*store, "durable", true, PAGE_BYTES, AckLevel::K_DURABLE);
    const CommitReceipt ownerPage = PutObject(*store, "owner", true, PAGE_BYTES, AckLevel::K_OWNER);
    const CommitReceipt privatePage = PutObject(*store, "private", false, PAGE_BYTES, AckLevel::K_OWNER);
    EXPECT_EQ(durablePage.ack, AckLevel::K_DURABLE);
    ManifestReceipt manifest;
    EXPECT_TRUE(store->PublishManifest(PageOf("durable", 1), AckLevel::K_DURABLE, &manifest).IsOk());
    EXPECT_EQ(manifest.ack, AckLevel::K_DURABLE);
    const int64_t durableVersion = manifest.manifestVersion;
    EXPECT_TRUE(store->PublishManifest(PageOf("owner", 1), AckLevel::K_OWNER, &manifest).IsOk());
    ReadLease lease;
    EXPECT_TRUE(store->AcquireRead(ObjectRef{ "durable", 1 }, 0, 0, &lease).IsOk());
    const int64_t before = store->Generation();

    store->Restart();
    EXPECT_TRUE(store->Generation() > before);
    EXPECT_EQ(store->LocalityOf("durable"), Locality::K_REMOTE);
    EXPECT_EQ(store->LocalityOf("owner"), Locality::K_REMOTE);
    EXPECT_EQ(store->LocalityOf("private"), Locality::K_MISSING);
    BoundPage page;
    Binding binding;
    EXPECT_TRUE(store->ReadBinding(lease, &page, &binding).Is(StatusCode::K_STALE));
    CommitReceipt queried;
    EXPECT_TRUE(store->QueryCommit(durablePage.opId, &queried).IsOk());
    EXPECT_EQ(queried.state, CommitState::K_COMMITTED);
    EXPECT_TRUE(store->QueryCommit(ownerPage.opId, &queried).Is(StatusCode::K_UNKNOWN_COMMIT));
    std::vector<LocationHint> hints;
    EXPECT_TRUE(store->Resolve(std::vector<std::string>{ "durable", "owner" }, &hints).IsOk());
    EXPECT_EQ(hints[0].manifestVersion, durableVersion);
    EXPECT_EQ(hints[1].manifestVersion, -1);
    EXPECT_TRUE(PrefetchAll(*store, "durable", 1, PAGE_BYTES)[0].status.IsOk());
    EXPECT_EQ(store->LocalityOf("durable"), Locality::K_LOCAL);
    LogicalRef logical;
    EXPECT_TRUE(store->Retain("durable", hints[0].manifestVersion, 3, &logical).IsOk());
}

TEST(Store, WithoutDurableBackendOnlyOwnerReceiptsAreGranted)
{
    std::unique_ptr<Store> store = OpenStore(1 << 20, false);
    const CommitReceipt receipt = PutObject(*store, "page.kv", true, PAGE_BYTES, AckLevel::K_DURABLE);
    EXPECT_EQ(receipt.ack, AckLevel::K_OWNER);
    ManifestReceipt manifest;
    EXPECT_TRUE(store->PublishManifest(PageOf("page.kv", 1), AckLevel::K_DURABLE, &manifest).IsOk());
    EXPECT_EQ(manifest.ack, AckLevel::K_OWNER);
}

TEST(Store, SpilledPageIsRestoredWithANewGeneration)
{
    std::unique_ptr<Store> store = OpenStore(1 << 20);
    PutObject(*store, "page.kv", false);
    ReadLease lease;
    EXPECT_TRUE(store->AcquireRead(ObjectRef{ "page.kv", 1 }, 0, 0, &lease).IsOk());
    EXPECT_TRUE(store->Spill("page.kv").Is(StatusCode::K_NO_CAPACITY));
    EXPECT_TRUE(store->Release(lease).IsOk());
    EXPECT_TRUE(store->Spill("page.kv").IsOk());
    EXPECT_EQ(store->LocalityOf("page.kv"), Locality::K_NEEDS_RESTORE);
    EXPECT_EQ(store->LocalBytesUsed(), 0);
    EXPECT_TRUE(PrefetchAll(*store, "page.kv", 1, PAGE_BYTES)[0].status.IsOk());
    EXPECT_TRUE(store->ReadBinding(lease, nullptr, nullptr).Is(StatusCode::K_INVALID_ARGUMENT));
}

TEST(Store, ConcurrentReadersAndEviction)
{
    std::unique_ptr<Store> store = OpenStore(1 << 20);
    PutObject(*store, "page.kv", true);
    std::atomic<bool> violated{ false };
    std::vector<std::thread> workers;
    for (int worker = 0; worker < 8; ++worker) {
        workers.emplace_back([&, worker]() {
            for (int round = 0; round < 200; ++round) {
                ReadLease lease;
                if (!store->AcquireRead(ObjectRef{ "page.kv", 1 }, 0, 0, &lease).IsOk()) {
                    violated = true;
                    return;
                }
                BoundPage page;
                Binding binding;
                if (!store->ReadBinding(lease, &page, &binding).IsOk() || page.base[PAGE_BYTES - 1] != PAGE_BYTES - 1) {
                    violated = true;
                }
                if (worker == 0) {
                    const Status evicted = store->Evict("page.kv");
                    if (evicted.IsOk() || evicted.Is(StatusCode::K_INTERNAL)) {
                        violated = true;
                    }
                }
                store->Release(lease);
            }
        });
    }
    for (std::thread &worker : workers) {
        worker.join();
    }
    EXPECT_FALSE(violated);
    EXPECT_EQ(store->LocalityOf("page.kv"), Locality::K_LOCAL);
    EXPECT_TRUE(store->Evict("page.kv").IsOk());
    EXPECT_EQ(store->LocalityOf("page.kv"), Locality::K_REMOTE);
}
