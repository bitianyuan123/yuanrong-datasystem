// SPDX-License-Identifier: Apache-2.0

#include <gtest/gtest.h>
#include "datasystem/worker/object_cache/packed_read_cleanup.h"
#include "datasystem/worker/object_cache/packed_read_lease.h"

namespace datasystem {
namespace object_cache {
namespace packed {
namespace {
using Result = CleanupResult;

TEST(PackedReadCleanup, WaitsForDetachAndDrainThenRetriesLostAck)
{
    auto registered = std::make_shared<int>(1);
    std::weak_ptr<int> original(registered);
    int polls = 0;
    int attempts = 0;
    int pins = 1;
    auto current = [&] {
        if (++polls == 2) {
            registered.reset();
        }
        return registered;
    };
    auto retire = [&] {
        if (++attempts == 1) {
            return Result::RETRY;
        }
        if (pins) {
            --pins;
            return Result::RETRY;
        }
        return Result::DRAINED;
    };
    auto result = DrainDisconnected(original, current, retire, [] { return false; }, [](auto) {});
    EXPECT_EQ(result, Result::DRAINED);
    EXPECT_EQ(attempts, 3);
    EXPECT_EQ(polls, 4);
    EXPECT_EQ(pins, 0);
}

TEST(PackedReadCleanup, NeverRetiresReusedIdentityOrLiveClient)
{
    auto registered = std::make_shared<int>(1);
    std::weak_ptr<int> original(registered);
    int retired = 0;
    auto current = [&] { return registered; };
    auto retire = [&] {
        ++retired;
        return Result::DRAINED;
    };
    auto stop = [] { return false; };
    EXPECT_EQ(DrainDisconnected(original, current, retire, stop, [](auto) {}), Result::EXHAUSTED);
    registered = std::make_shared<int>(1);
    EXPECT_EQ(DrainDisconnected(original, current, retire, stop, [](auto) {}), Result::REPLACED);
    EXPECT_EQ(retired, 0);
}

TEST(PackedReadCleanup, DoesNotForceReleaseAfterQuarantineOrStop)
{
    std::weak_ptr<int> original;
    auto current = [] { return std::shared_ptr<int>(); };
    int retired = 0;
    auto retire = [&] {
        ++retired;
        return Result::RETAINED;
    };
    EXPECT_EQ(DrainDisconnected(original, current, retire, [] { return false; }, [](auto) {}), Result::RETAINED);
    EXPECT_EQ(DrainDisconnected(original, current, retire, [] { return true; }, [](auto) {}), Result::STOPPING);
    EXPECT_EQ(retired, 1);
}

TEST(PackedReadCleanup, DisconnectFencesInflightReadsAndOnlyReleasesMatchingLedgerEntries)
{
    struct Grant {
        ReadState state;
        uint64_t charge = 32;
    };
    ReadLedger<Grant> ledger;
    auto own = std::make_shared<Grant>(Grant{ ReadState::READY });
    auto other = std::make_shared<Grant>(Grant{ ReadState::READY });
    ASSERT_TRUE(ledger.Insert({ "departing", "shared" }, own, 64, 2));
    ASSERT_TRUE(ledger.Insert({ "peer", "shared" }, other, 64, 2));
    ASSERT_TRUE(ledger.Enter("departing", { "shared" }));

    int delays = 0;
    int releases = 0;
    auto delay = [&](auto) {
        if (++delays == 1) {
            EXPECT_EQ(own->state, ReadState::READY);
            ledger.Leave("departing", { "shared" });
        }
    };
    auto retire = [&] {
        std::vector<std::string> keys;
        if (!ledger.EnterClient("departing", keys)) {
            return Result::RETRY;
        }
        EXPECT_EQ(keys, std::vector<std::string>{ "shared" });
        EXPECT_FALSE(ledger.Enter("departing", keys));
        EXPECT_TRUE(BeginRetire(std::vector<std::shared_ptr<Grant>>{ own }));
        if (++releases == 1) {
            ledger.Leave("departing", keys);
            return Result::RETRY;
        }
        ledger.Erase({ "departing", "shared" }, own);
        ledger.Leave("departing", keys);
        return Result::DRAINED;
    };
    auto current = [] { return std::shared_ptr<int>(); };
    EXPECT_EQ(DrainDisconnected(std::weak_ptr<int>(), current, retire, [] { return false; }, delay), Result::DRAINED);
    EXPECT_EQ(releases, 2);
    EXPECT_FALSE(ledger.Find({ "departing", "shared" }));
    EXPECT_EQ(ledger.Find({ "peer", "shared" }), other);
    EXPECT_EQ(other->state, ReadState::READY);
    EXPECT_TRUE(ledger.Insert({ "new", "shared" }, own, 64, 2));
}

TEST(PackedReadCleanup, BusyClientCannotHoldGcIndefinitely)
{
    std::weak_ptr<int> original;
    int attempts = 0;
    auto current = [] { return std::shared_ptr<int>(); };
    auto retire = [&] {
        ++attempts;
        return Result::RETRY;
    };
    std::chrono::milliseconds delayed{};
    auto wait = [&](auto ms) { delayed += ms; };
    EXPECT_EQ(DrainDisconnected(original, current, retire, [] { return false; }, wait), Result::EXHAUSTED);
    EXPECT_EQ(attempts, 8);
    EXPECT_LT(delayed, std::chrono::seconds(2));
}
}  // namespace
}  // namespace packed
}  // namespace object_cache
}  // namespace datasystem
