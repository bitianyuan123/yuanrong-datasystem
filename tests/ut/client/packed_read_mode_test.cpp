// SPDX-License-Identifier: Apache-2.0

#include <gtest/gtest.h>
#include "datasystem/client/object_cache/client_worker_api/packed_read_mode.h"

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
    EXPECT_FALSE(PackedReadRequestAllowed(static_cast<Mode>(4), true, false));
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
}  // namespace
}  // namespace object_cache
}  // namespace datasystem
