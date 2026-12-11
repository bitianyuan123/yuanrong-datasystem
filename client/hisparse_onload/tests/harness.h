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
 * Description: GoogleTest-compatible shims so the same test files run in the standalone build.
 */
#ifndef DATASYSTEM_CLIENT_HISPARSE_ONLOAD_TESTS_HARNESS_H
#define DATASYSTEM_CLIENT_HISPARSE_ONLOAD_TESTS_HARNESS_H

#if HISPARSE_ONLOAD_USE_GTEST
#include <gtest/gtest.h>
#else
#include <cstdio>
#include <exception>
#include <string>
#include <vector>

namespace datasystem {
namespace hisparse_onload_test {
struct TestCase {
    std::string name;
    void (*body)();
};

inline std::vector<TestCase> &Registry()
{
    static std::vector<TestCase> registry;
    return registry;
}

inline int &FailureCount()
{
    static int failures = 0;
    return failures;
}

struct Registrar {
    Registrar(const std::string &name, void (*body)())
    {
        Registry().push_back(TestCase{ name, body });
    }
};

inline int RunAll()
{
    for (const TestCase &test : Registry()) {
        const int before = FailureCount();
        try {
            test.body();
        } catch (const std::exception &error) {
            ++FailureCount();
            std::fprintf(stderr, "%s: unexpected exception: %s\n", test.name.c_str(), error.what());
        }
        std::printf("[ %s ] %s\n", before == FailureCount() ? " OK " : "FAIL", test.name.c_str());
    }
    std::printf("%zu tests, %d failed\n", Registry().size(), FailureCount());
    return FailureCount() == 0 ? 0 : 1;
}
}  // namespace hisparse_onload_test
}  // namespace datasystem

#define HISPARSE_TEST_2(suite, name) suite##_##name##_body
#define HISPARSE_TEST_1(suite, name) HISPARSE_TEST_2(suite, name)
#define TEST(suite, name)                                                                        \
    static void HISPARSE_TEST_1(suite, name)();                                                  \
    static const bool suite##_##name##_registered =                                              \
        (datasystem::hisparse_onload_test::Registrar(#suite "." #name, &HISPARSE_TEST_1(suite, name)), true); \
    static void HISPARSE_TEST_1(suite, name)()

#define HISPARSE_CHECK(condition, expression)                                                                    \
    do {                                                                                                         \
        if (!(condition)) {                                                                                      \
            ++datasystem::hisparse_onload_test::FailureCount();                                                  \
            std::fprintf(stderr, "%s:%d: %s\n", __FILE__, __LINE__, expression);                                 \
        }                                                                                                        \
    } while (false)

#define EXPECT_TRUE(condition) HISPARSE_CHECK((condition), #condition)
#define EXPECT_FALSE(condition) HISPARSE_CHECK(!(condition), #condition)
#define EXPECT_EQ(actual, expected) HISPARSE_CHECK((actual) == (expected), #actual " == " #expected)
#define EXPECT_NE(actual, expected) HISPARSE_CHECK((actual) != (expected), #actual " != " #expected)
#define ASSERT_TRUE(condition)                                                                                   \
    do {                                                                                                         \
        if (!(condition)) {                                                                                      \
            ++datasystem::hisparse_onload_test::FailureCount();                                                  \
            std::fprintf(stderr, "%s:%d: %s\n", __FILE__, __LINE__, #condition);                                 \
            return;                                                                                              \
        }                                                                                                        \
    } while (false)
#define ASSERT_EQ(actual, expected) ASSERT_TRUE((actual) == (expected))
#endif
#endif  // DATASYSTEM_CLIENT_HISPARSE_ONLOAD_TESTS_HARNESS_H
