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

// Run only as the dedicated ds_ut_urma_packed_loopback target or via
// bazel test --config=urma_mock //tests/ut/common/rdma:urma_packed_loopback_test
// Each process logs two Packed UDMA rail entries and two connection removals. A non-converged Jetty
// warning during shutdown means provider cleanup was deferred. Passing checks do not prove flush convergence.
#include <spawn.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>

#include <array>
#include <cstdlib>
#include <cstring>
#include <optional>
#include <string>
#include <vector>

#include <gtest/gtest.h>

#include "datasystem/common/flags/common_flags.h"
#include "datasystem/common/rdma/urma_manager.h"
#include "datasystem/common/util/request_context.h"

namespace datasystem {
namespace {
constexpr int SOURCE_PORT = 19122;
constexpr int TARGET_PORT = 19121;
constexpr auto HOST = "127.0.0.1";
constexpr auto PEER_FD = "DS_MOCK_PACKED_PEER_FD";
constexpr size_t RAILS = 2;
constexpr uint8_t CANARY = 0xbb;

#define ASSERT_PACKED_OK(call)                   \
    do {                                         \
        auto rc = (call);                        \
        ASSERT_TRUE(rc.IsOk()) << rc.ToString(); \
    } while (false)

bool Send(int fd, const std::string &data)
{
    return send(fd, data.data(), data.size(), MSG_NOSIGNAL) == static_cast<ssize_t>(data.size());
}

std::string Receive(int fd)
{
    std::array<char, 65536> packet;
    const ssize_t n = recv(fd, packet.data(), packet.size(), MSG_TRUNC);
    return n > 0 && static_cast<size_t>(n) <= packet.size() ? std::string(packet.data(), n) : std::string{};
}

void ReceiveRows(UrmaManager &manager, int socketFd, uint8_t *window, size_t size)
{
    UrmaHandshakeReqPb packet;
    auto info = manager.GetLocalUrmaInfo();
    const auto peer = HostPort(HOST, SOURCE_PORT).ToString();
    ASSERT_PACKED_OK(manager.GetOrCreateLocalJetty(peer, info.jfrId, JettyType::RECV));
    info.ToProto(packet);
    ASSERT_PACKED_OK(manager.GetSegmentInfo(packet));
    ASSERT_PACKED_OK(manager.AddPackedHandshakes(peer, packet));
    ASSERT_TRUE(ValidPackedPeers(packet, RAILS));
    ASSERT_TRUE(Send(socketFd, packet.SerializeAsString()));
    UrmaHandshakeRspPb reply;
    ASSERT_TRUE(reply.ParseFromString(Receive(socketFd)));
    ASSERT_TRUE(ValidPackedPeers(reply.hand_shake(), RAILS));
    auto truncated = reply;
    truncated.mutable_hand_shake()->clear_packed_rails();
    ASSERT_EQ(manager.FinalizePackedHandshakes(truncated).GetCode(), K_NOT_SUPPORTED);
    ASSERT_PACKED_OK(manager.FinalizePackedHandshakes(reply));
    for (size_t i = 0; i < RAILS; ++i) {
        ASSERT_PACKED_OK(manager.PackedRail(i).CheckUrmaConnectionStable(peer, reply.hand_shake().urma_instance_id()));
    }
    ASSERT_TRUE(Send(socketFd, "ready"));
    ASSERT_EQ(Receive(socketFd), "done");
    std::vector<uint8_t> expected(size, CANARY);
    for (size_t i = 0; i < 8; ++i) {
        expected[1 + i] = 1 + 2 * i;
    }
    ASSERT_EQ(std::memcmp(window, expected.data(), size), 0);
    ASSERT_TRUE(Send(socketFd, "checked"));
}

void SendRows(UrmaManager &manager, int socketFd, uint8_t *window, size_t size)
{
    const uint64_t va = reinterpret_cast<uint64_t>(window);
    for (size_t j = 0; j < 16; ++j) {
        window[size / 2 + j] = j + 1;
    }
    UrmaHandshakeReqPb request;
    ASSERT_TRUE(request.ParseFromString(Receive(socketFd)));
    ASSERT_TRUE(ValidPackedPeers(request, RAILS));
    ASSERT_EQ(request.seg_infos_size(), 1);
    ASSERT_EQ(request.packed_rails(0).seg_infos_size(), 1);
    const uint64_t dest = request.seg_infos(0).seg().va();
    ASSERT_EQ(request.packed_rails(0).seg_infos(0).seg().va(), dest);
    auto duplicate = request;
    duplicate.mutable_packed_rails(0)->set_eid(request.eid());
    UrmaHandshakeRspPb response;
    ASSERT_EQ(manager.ExchangePackedHandshakes(duplicate, response).GetCode(), K_INVALID);
    ASSERT_PACKED_OK(manager.ExchangePackedHandshakes(request, response));
    ASSERT_TRUE(Send(socketFd, response.SerializeAsString()));
    ASSERT_EQ(Receive(socketFd), "ready");

    std::array<std::vector<uint64_t>, RAILS> events;
    const std::string stale = request.urma_instance_id() + ".stale";
    for (size_t i = 0; i < RAILS; ++i) {
        auto &rail = manager.PackedRail(i);
        RemoteSegInfo target{ dest, 1 + 4 * i, HOST, TARGET_PORT };
        target.packedSgeLimit = 2;
        std::vector<LocalSgeInfo> spans;
        for (uint64_t j = 0; j < 4; ++j) {
            spans.push_back(LocalSgeInfo{ va, size, va + size / 2, 2 * j + i * 8, 1, 0 });
        }
        bool posted = false;
        target.packedInstance = &stale;
        ASSERT_EQ(rail.UrmaGatherWrite(target, spans, false, events[i], std::nullopt, nullptr, &posted).GetCode(),
                  K_URMA_NEED_CONNECT);
        ASSERT_FALSE(posted);
        ASSERT_TRUE(events[i].empty());
        target.packedInstance = &request.urma_instance_id();
        ASSERT_PACKED_OK(rail.UrmaGatherWrite(target, spans, false, events[i], std::nullopt, nullptr, &posted));
        ASSERT_TRUE(posted);
        ASSERT_EQ(events[i].size(), 2u);
    }
    ASSERT_PACKED_OK(manager.PackedRail(1).WaitGatherEvents(events[1]));
    ASSERT_PACKED_OK(manager.PackedRail(0).WaitGatherEvents(events[0]));
    ASSERT_TRUE(Send(socketFd, "done"));
    ASSERT_EQ(Receive(socketFd), "checked");
}

void RunPeer(int socketFd, bool source)
{
    timeval timeout{ 10, 0 };
    ASSERT_EQ(setsockopt(socketFd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)), 0);
    ASSERT_EQ(setenv("DS_HISPARSE_UDMA_RAILS", "udma2:0,udma5:0", 1), 0);
    FLAGS_urma_send_jetty_lane_pool_size = 4;
    InitRequestContext();
    ScopedRequestContext context;
    GetRequestContext()->reqTimeoutDuration.Init(20000);
    auto &manager = UrmaManager::Instance();
    ASSERT_PACKED_OK(manager.Init(HostPort(HOST, source ? SOURCE_PORT : TARGET_PORT)));
    ASSERT_EQ(manager.PackedRailCount(), RAILS);
    const size_t size = 2 * getpagesize();
    // Both registrations must outlive the singleton, including any deferred provider cleanup.
    auto *window =
        static_cast<uint8_t *>(mmap(nullptr, size, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0));
    ASSERT_NE(window, MAP_FAILED);
    ASSERT_PACKED_OK(manager.RegisterSegment(reinterpret_cast<uint64_t>(window), size));
    std::memset(window, CANARY, size);
    if (source) {
        SendRows(manager, socketFd, window, size);
    } else {
        ReceiveRows(manager, socketFd, window, size);
    }
    const auto peer = HostPort(HOST, source ? TARGET_PORT : SOURCE_PORT).ToString();
    ASSERT_PACKED_OK(manager.RemoveRemoteDevice(peer));
    for (size_t i = 0; i < RAILS; ++i) {
        ASSERT_EQ(manager.PackedRail(i).CheckUrmaConnectionStable(peer).GetCode(), K_URMA_NEED_CONNECT);
    }
}

TEST(UrmaPackedLoopbackTest, IndependentWorkers)
{
    if (const auto *fd = std::getenv(PEER_FD)) {
        const int child = std::atoi(fd);
        RunPeer(child, true);
        close(child);
        return;
    }
    int peers[2];
    ASSERT_EQ(socketpair(AF_UNIX, SOCK_SEQPACKET, 0, peers), 0);
    posix_spawn_file_actions_t actions;
    ASSERT_EQ(posix_spawn_file_actions_init(&actions), 0);
    ASSERT_EQ(posix_spawn_file_actions_addclose(&actions, peers[0]), 0);
    ASSERT_EQ(setenv(PEER_FD, std::to_string(peers[1]).c_str(), 1), 0);
    char path[] = "/proc/self/exe";
    char filter[] = "--gtest_filter=UrmaPackedLoopbackTest.IndependentWorkers";
    char output[] = "--gtest_output=";
    char *args[] = { path, filter, output, nullptr };
    pid_t pid;
    const auto rc = posix_spawn(&pid, path, &actions, nullptr, args, environ);
    unsetenv(PEER_FD);
    posix_spawn_file_actions_destroy(&actions);
    close(peers[1]);
    ASSERT_EQ(rc, 0);
    RunPeer(peers[0], false);
    close(peers[0]);
    int status = 0;
    ASSERT_EQ(waitpid(pid, &status, 0), pid);
    ASSERT_TRUE(WIFEXITED(status));
    ASSERT_EQ(WEXITSTATUS(status), 0);
}

#undef ASSERT_PACKED_OK
}  // namespace
}  // namespace datasystem
