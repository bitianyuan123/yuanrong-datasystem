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

#include <gtest/gtest.h>
#include "datasystem/common/object_cache/native_row_plan.h"

namespace datasystem::native_rows {
namespace {
const Layout c4{ 64, 37440, { { 0, 576, 576 }, { 36864, 8, 8 } } };
const Layout linear{ 1, 584, { { 0, 576, 576 }, { 576, 8, 8 } } };

TEST(NativeRows, ExactC4DedupAndScatter)
{
    auto sel = Select({ { 1, 127, 0 }, { 1, 126, 1 }, { 1, 127, 0 }, { 2, 63, 2 } }, 64, 3);
    ASSERT_EQ(sel->pages.size(), 2U);
    EXPECT_EQ(sel->pages[0], Selection::Page(1, 1, 3ULL << 62, 63));
    auto plan = Build(*sel, { 74880 }, { { 0, 37440 }, { 0, 37440 } }, c4, linear, { 3 * 584 });
    ASSERT_NE(plan, nullptr);
    ASSERT_EQ(plan->ranges.size(), 2U);
    EXPECT_EQ(plan->size, 1168U);
    EXPECT_EQ(plan->copied, 1752U);
    EXPECT_EQ(plan->ranges[0].offset, 37440 + 62 * 576);
    EXPECT_EQ(plan->spans[0], (Row{ 576, 0, 576 }));
    EXPECT_EQ(plan->spans[1], (Row{ 1160, 576, 8 }));
    EXPECT_EQ(plan->spans[4], (Row{ 576, 1168, 576 }));
}

TEST(NativeRows, MultiLayerSortedByParentAndSource)
{
    auto sel = Select({ { 0, 2, 0 }, { 0, 0, 1 } }, 64, 2);
    auto plan = Build(*sel, { 37440, 37440 }, { { 1, 0 }, { 0, 0 } }, c4, linear, { 1168, 1168 });
    ASSERT_NE(plan, nullptr);
    ASSERT_EQ(plan->ranges.size(), 8U);
    ASSERT_EQ(plan->spans.size(), 8U);
    EXPECT_EQ(plan->sizes, (std::vector<uint64_t>{ 1168, 1168 }));
    EXPECT_EQ(plan->spans[0], (Row{ 1168 + 576, 0, 576 }));
    EXPECT_EQ(plan->spans[6], (Row{ 0, 584, 576 }));
}

TEST(NativeRows, SplitPrivateTailKeepsGlobalDestinations)
{
    auto sel = Select({ { 0, 66, 0 }, { 0, 0, 1 }, { 0, 65, 2 } }, 64, 3);
    const auto [cold, local] = Split(*sel, { 0 });
    ASSERT_EQ(local.size(), 1U);
    EXPECT_EQ(local[0], (LocalRows::value_type{ { 2, 0 }, { 1, 2 } }));
    ASSERT_EQ(cold->items.size(), 1U);
    EXPECT_EQ(cold->items[0].page, 0U);
    EXPECT_EQ(cold->items[0].target, 1U);
    EXPECT_THROW(Split(*sel, { 0, 0 }), std::invalid_argument);
    EXPECT_THROW(Split(*sel, { 2 }), std::invalid_argument);
}

TEST(NativeRows, InvalidPlanDoesNotSubmit)
{
    EXPECT_THROW(Select({ { 0, -1, 0 } }, 64, 1), std::invalid_argument);
    EXPECT_THROW(Select({ { 0, 1, 1 } }, 64, 1), std::invalid_argument);
    EXPECT_THROW(Select({ { 0, 1, 0 }, { 1, 1, 0 } }, 64, 1), std::invalid_argument);
    auto sel = Select({ { 0, 0, 0 } }, 64, 1);
    EXPECT_THROW(Build(*sel, { 37440 }, { { 0, 0 } }, c4, linear, { 583 }), std::invalid_argument);
    EXPECT_THROW(Build(*sel, { UINT64_MAX }, { { 0, UINT64_MAX - 1 } }, c4, linear, { 584 }), std::invalid_argument);
    EXPECT_THROW(Build(*sel, { 37440 }, { { 1, 0 } }, c4, linear, { 584 }), std::invalid_argument);
    EXPECT_THROW(Build(*sel, { 37440 }, {}, c4, linear, { 584 }), std::invalid_argument);
}

TEST(NativeRows, RefuseFragmentedObjectBeforeIO)
{
    std::vector<Row> rows;
    for (int i = 0; i < 257; ++i) {
        rows.push_back({ 0, i * 2, i });
    }
    Layout layout{ 1024, 1024, { { 0, 1, 1 } } };
    auto sel = Select(rows, 1024, 257);
    EXPECT_EQ(Build(*sel, { 1024 }, { { 0, 0 } }, layout, layout, { 1024 }), nullptr);
}
}  // namespace
}  // namespace datasystem::native_rows
