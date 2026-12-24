// SPDX-License-Identifier: Apache-2.0

#include <gtest/gtest.h>
#include "datasystem/client/object_cache/client_worker_api/packed_read_mode.h"
#include "datasystem/client/object_cache/client_worker_api/direct_read_grant.h"

namespace datasystem {
namespace object_cache {
namespace {
using Mode = PackedReadMode;

TEST(PackedReadModeTest, PackedWorkerOperationsAreExplicit)
{
    EXPECT_TRUE(PackedReadRequestAllowed(Mode::ORDINARY, false, false));
    EXPECT_TRUE(PackedReadRequestAllowed(Mode::ORDINARY, true, true));
    EXPECT_TRUE(PackedReadRequestAllowed(Mode::WORKER_READ, true, true));
    EXPECT_FALSE(PackedReadRequestAllowed(Mode::WORKER_READ, true, false));
    EXPECT_FALSE(PackedReadRequestAllowed(Mode::WORKER_READ, false, true));
    EXPECT_TRUE(PackedReadRequestAllowed(Mode::RELEASE, true, false));
    EXPECT_FALSE(PackedReadRequestAllowed(Mode::RELEASE, false, false));
    EXPECT_FALSE(PackedReadRequestAllowed(Mode::RELEASE, true, true));
    EXPECT_FALSE(PackedReadRequestAllowed(static_cast<Mode>(3), true, true));
}

TEST(PackedReadModeTest, LegacyOrPartialRepliesCannotConfirmWorkerRead)
{
    EXPECT_TRUE(PackedReadAckMatches(Mode::ORDINARY, 9216, 1, 0, 0));
    EXPECT_FALSE(PackedReadAckMatches(Mode::WORKER_READ, 9216, 1, 0, 0));
    EXPECT_FALSE(PackedReadAckMatches(Mode::WORKER_READ, 9216, 0, 1, 9216));
    EXPECT_FALSE(PackedReadAckMatches(Mode::WORKER_READ, 9216, 1, 1, 4608));
    EXPECT_FALSE(PackedReadAckMatches(Mode::WORKER_READ, 9216, 1, 1, 37440));
    EXPECT_FALSE(PackedReadAckMatches(Mode::WORKER_READ, 0, 1, 1, 0));
    EXPECT_TRUE(PackedReadAckMatches(Mode::WORKER_READ, 9216, 1, 1, 9216));
}

TEST(PackedReadModeTest, PrepareCannotReturnDataOrMasqueradeAsRetirement)
{
    EXPECT_TRUE(PackedReadRequestAllowed(Mode::PREPARE, true, false));
    EXPECT_FALSE(PackedReadRequestAllowed(Mode::PREPARE, true, true));
    EXPECT_FALSE(PackedReadRequestAllowed(Mode::PREPARE, false, false));
    EXPECT_FALSE(PackedReadRequestAllowed(static_cast<Mode>(6), true, false));
    EXPECT_FALSE(PackedReadAckMatches(Mode::PREPARE, 0, 1, 2, 0));
    EXPECT_FALSE(PackedReadAckMatches(Mode::PREPARE, 0, 1, 3, 1));
    EXPECT_FALSE(PackedReadAckMatches(Mode::PREPARE, 0, 1, 0, 0));
    EXPECT_TRUE(PackedReadAckMatches(Mode::PREPARE, 0, 1, 3, 0));
}

TEST(PackedReadModeTest, RetirementRequiresExplicitEmptyAck)
{
    EXPECT_FALSE(PackedReadAckMatches(Mode::RELEASE, 0, 0, 0, 0));
    EXPECT_FALSE(PackedReadAckMatches(Mode::RELEASE, 0, 1, 0, 0));
    EXPECT_FALSE(PackedReadAckMatches(Mode::RELEASE, 0, 1, 2, 1));
    EXPECT_FALSE(PackedReadAckMatches(Mode::RELEASE, 1, 1, 2, 0));
    EXPECT_TRUE(PackedReadAckMatches(Mode::RELEASE, 0, 1, 2, 0));
}

TEST(PackedReadModeTest, DirectGrantCannotBeConfirmedByOrdinaryWorkerRead)
{
    EXPECT_TRUE(DirectReadControl(Mode::DIRECT_PREPARE));
    EXPECT_TRUE(DirectReadControl(Mode::DIRECT_RELEASE));
    EXPECT_TRUE(PackedReadRequestAllowed(Mode::DIRECT_PREPARE, true, false));
    EXPECT_TRUE(PackedReadRequestAllowed(Mode::DIRECT_RELEASE, true, false));
    EXPECT_FALSE(PackedReadRequestAllowed(Mode::DIRECT_PREPARE, false, false));
    EXPECT_FALSE(PackedReadRequestAllowed(Mode::DIRECT_RELEASE, true, true));
    EXPECT_FALSE(PackedReadAckMatches(Mode::DIRECT_PREPARE, 0, 1, 3, 0));
    EXPECT_FALSE(PackedReadAckMatches(Mode::DIRECT_RELEASE, 0, 1, 2, 0));
    EXPECT_FALSE(PackedReadAckMatches(Mode::DIRECT_RELEASE, 0, 1, 5, 1));
    EXPECT_TRUE(PackedReadAckMatches(Mode::DIRECT_PREPARE, 0, 1, 4, 0));
    EXPECT_TRUE(PackedReadAckMatches(Mode::DIRECT_RELEASE, 0, 1, 5, 0));
}

TEST(PackedReadModeTest, DirectControlValidatesIdentityAndBounds)
{
    std::string session(32, 'a');
    EXPECT_TRUE(direct_read::ValidOptions({ session, 1 }));
    EXPECT_TRUE(direct_read::ValidOptions({ session, 4 }));
    EXPECT_FALSE(direct_read::ValidOptions({ session, 0 }));
    EXPECT_FALSE(direct_read::ValidOptions({ session, 5 }));
    session.back() = 'A';
    EXPECT_FALSE(direct_read::ValidOptions({ session, 1 }));
    const std::string digest(64, 'b');
    auto key = [&](std::string size) { return "hs1." + digest + ".m.data3." + digest + "." + size + "." + digest; };
    EXPECT_EQ(direct_read::ObjectSize(key("9408")), 9408U);
    EXPECT_EQ(direct_read::ObjectSize(key("00")), 0U);
    EXPECT_EQ(direct_read::ObjectSize(key("18446744073709551616")), 0U);
    EXPECT_FALSE(direct_read::ValidKeys({}));
    EXPECT_FALSE(direct_read::ValidKeys({ key("1"), key("1") }));
    EXPECT_FALSE(direct_read::ValidKeys({ "tenant$" + key("1") }));
    EXPECT_TRUE(direct_read::ValidKeys({ key("1"), key("2") }));
    EXPECT_TRUE(direct_read::ValidUuid("dddddddd-eeee-ffff-1234-0123456789ab"));
    EXPECT_FALSE(direct_read::ValidUuid("dddddddd-eeee-ffff-1234-0123456789az"));
}

TEST(PackedReadModeTest, DirectSegmentRejectsArenaCredentialsAndPaddingExposure)
{
    std::string wire(48, '\0');
    wire[0] = 1;
    wire[30] = 0x10;
    wire[38] = 0x20;
    wire[43] = 0x41;
    wire[47] = 7;
    EXPECT_TRUE(direct_read::ValidSegment(wire, 4097, 4096));
    EXPECT_FALSE(direct_read::ValidSegment(wire, 4096, 4096));
    EXPECT_FALSE(direct_read::ValidSegment(wire, 8193, 4096));
    EXPECT_FALSE(direct_read::ValidSegment(wire, UINT64_MAX, 4096));
    EXPECT_FALSE(direct_read::ValidSegment(wire.substr(1), 4097, 4096));
    wire[31] = 1;
    EXPECT_FALSE(direct_read::ValidSegment(wire, 4097, 4096));
    wire[31] = 0;
    wire[43] = static_cast<char>(0xc1);
    EXPECT_FALSE(direct_read::ValidSegment(wire, 4097, 4096));
    wire[43] = 0x41;
    wire[46] = static_cast<char>(0xac);
    wire[47] = static_cast<char>(0xfe);
    EXPECT_FALSE(direct_read::ValidSegment(wire, 4097, 4096));
}

TEST(PackedReadModeTest, DirectAcknowledgementBindsExactSessionAndBatch)
{
    const std::string session(32, 'd');
    const DirectReadOptions options{ session, 2 };
    EXPECT_TRUE(direct_read::ValidAck(options, session, 2, 3, 3));
    EXPECT_TRUE(direct_read::ValidAck(options, session, 2, 0, 0));
    EXPECT_FALSE(direct_read::ValidAck(options, std::string(32, 'e'), 2, 3, 3));
    EXPECT_FALSE(direct_read::ValidAck(options, session, 1, 3, 3));
    EXPECT_FALSE(direct_read::ValidAck(options, session, 2, 0, 3));
    EXPECT_FALSE(direct_read::ValidAck(options, session, 2, 1, 0));
}

TEST(PackedReadModeTest, DirectRetirementCannotMoveToReconnectedWorker)
{
    DirectReadRoutes routes;
    std::string session(32, 'e');
    DirectReadOptions options{ session, 2 };
    std::string digest(64, 'a');
    auto key = [&](const std::string &size) {
        return "hs1." + digest + ".m.data2." + digest + "." + size + "." + digest;
    };
    const std::vector<std::string> both{ key("16"), key("32") };
    ASSERT_TRUE(routes.Begin(options, "id", "worker", 1, both, false));
    EXPECT_FALSE(routes.Begin(options, "id", "worker", 1, both, true));
    routes.Finish(options, both, false);
    EXPECT_FALSE(routes.Begin(options, "other", "worker", 1, both, true));
    EXPECT_FALSE(routes.Begin(options, "id", "standby", 1, both, true));
    EXPECT_FALSE(routes.Begin(options, "id", "worker", 2, both, true));
    EXPECT_FALSE(routes.Begin({ session, 1 }, "id", "worker", 1, both, true));
    ASSERT_TRUE(routes.Begin(options, "id", "worker", 1, { both[0] }, true));
    routes.Finish(options, { both[0] }, true);
    EXPECT_FALSE(routes.Begin(options, "id", "worker", 1, both, false));
    ASSERT_TRUE(routes.Begin(options, "id", "worker", 1, { both[1] }, true));
    routes.Finish(options, { both[1] }, false);
    EXPECT_FALSE(routes.Begin(options, "id", "worker", 2, both, true));
    ASSERT_TRUE(routes.Begin(options, "id", "worker", 1, both, true));
    routes.Finish(options, both, true);
}
}  // namespace
}  // namespace object_cache
}  // namespace datasystem
