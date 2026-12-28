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
// The worker pair uses two rails. Test primary-only and dual-rail SDK clients. A non-converged Jetty
// warning during shutdown means provider cleanup was deferred. Passing checks do not prove flush convergence.
#include <spawn.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cstdlib>
#include <cstring>
#include <optional>
#include <string>
#include <vector>

#include <gtest/gtest.h>

#include "datasystem/common/flags/common_flags.h"
#include "datasystem/common/rdma/fast_transport_manager_wrapper.h"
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
constexpr size_t READ_ROWS = 128;
constexpr size_t READ_STRIDE = 160;
constexpr size_t READ_WIDTH = 128;
constexpr size_t DST_OFFSET = 32;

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
    ASSERT_EQ(reply.hand_shake().seg_infos_size(), 1);
    UrmaRemoteAddrPb remote;
    remote.mutable_request_address()->CopyFrom(reply.hand_shake().address());
    remote.set_seg_va(reply.hand_shake().seg_infos(0).seg().va());
    remote.set_seg_data_offset(size / 2);
    auto instance = reply.hand_shake().urma_instance_id();
    auto base = reinterpret_cast<uint64_t>(window);
    NativeReadStats stats;
    auto budget = [] { return 2500; };
    auto read = [&](const std::vector<NativeReadSpan> &ranges) {
        return UrmaReadRanges(ranges, base, size, base + DST_OFFSET, size - DST_OFFSET, stats, budget);
    };
    EXPECT_EQ(read({ { remote, 0, READ_WIDTH, instance + ".stale" } }).GetCode(), K_URMA_NEED_CONNECT);
    EXPECT_TRUE(stats.drained);
    EXPECT_EQ(stats.wrs, 0u);
    EXPECT_EQ(read({ { remote, size / 2, 1, instance } }).GetCode(), K_INVALID);
    EXPECT_EQ(stats.posts, 0u);

    std::vector<NativeReadSpan> rows;
    for (size_t i = 0; i < READ_ROWS; ++i) {
        rows.push_back({ remote, i * READ_STRIDE, READ_WIDTH, instance });
        for (size_t j = 0; j < READ_WIDTH; ++j) {
            expected[DST_OFFSET + i * READ_WIDTH + j] = static_cast<uint8_t>(1 + i * READ_STRIDE + j);
        }
    }
    ASSERT_PACKED_OK(read(rows));
    ASSERT_TRUE(stats.drained);
    ASSERT_EQ(stats.bytes, READ_ROWS * READ_WIDTH);
    ASSERT_EQ(stats.wrs, READ_ROWS);
    ASSERT_EQ(stats.completed, stats.wrs);
    ASSERT_EQ(stats.posts, READ_ROWS / urma_read::CHAIN);
    ASSERT_EQ(stats.rails, RAILS);
    ASSERT_EQ(stats.railBytes[0], stats.railBytes[1]);
    ASSERT_EQ(std::memcmp(window, expected.data(), size), 0);
    ASSERT_TRUE(Send(socketFd, "checked"));
}

void SendRows(UrmaManager &manager, int socketFd, uint8_t *window, size_t size)
{
    const uint64_t va = reinterpret_cast<uint64_t>(window);
    for (size_t j = 0; j < READ_ROWS * READ_STRIDE; ++j) {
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
        ASSERT_EQ(rail.UrmaGatherWriteTracked(target, spans, false, events[i], std::nullopt, nullptr, &posted).GetCode(),
                  K_URMA_NEED_CONNECT);
        ASSERT_FALSE(posted);
        ASSERT_TRUE(events[i].empty());
        target.packedInstance = &request.urma_instance_id();
        ASSERT_PACKED_OK(rail.UrmaGatherWriteTracked(target, spans, false, events[i], std::nullopt, nullptr, &posted));
        ASSERT_TRUE(posted);
        ASSERT_EQ(events[i].size(), 2u);
    }
    ASSERT_PACKED_OK(manager.PackedRail(1).WaitGatherEvents(events[1]));
    ASSERT_PACKED_OK(manager.PackedRail(0).WaitGatherEvents(events[0]));
    ASSERT_TRUE(Send(socketFd, "done"));
    ASSERT_EQ(Receive(socketFd), "checked");
}

void ReadAsClient(UrmaManager &manager, int fd, size_t segments)
{
    const auto peer = HostPort(HOST, SOURCE_PORT).ToString();
    UrmaHandshakeReqPb req;
    ASSERT_PACKED_OK(ConstructHandshakePb(peer, req, "native-read-client"));
    ASSERT_FALSE(req.client_id().empty());
    ASSERT_TRUE(ValidPackedPeers(req, manager.PackedRailCount(), true));
    ASSERT_TRUE(Send(fd, req.SerializeAsString()));
    UrmaHandshakeRspPb reply;
    ASSERT_TRUE(reply.ParseFromString(Receive(fd)));
    ASSERT_TRUE(reply.has_hand_shake());
    const auto &remote = reply.hand_shake();
    ASSERT_EQ(remote.address().host(), HOST);
    ASSERT_EQ(remote.address().port(), SOURCE_PORT);
    ASSERT_FALSE(remote.urma_instance_id().empty());
    ASSERT_EQ(static_cast<size_t>(remote.seg_infos_size()), segments);
    UrmaRemoteAddrPb binding;
    ASSERT_TRUE(binding.ParseFromString(Receive(fd)));
    ASSERT_TRUE(binding.client_id().empty());
    ASSERT_TRUE(std::any_of(remote.seg_infos().begin(), remote.seg_infos().end(), [&](const auto &entry) {
        return entry.seg().va() == binding.seg_va();
    }));
    ASSERT_EQ(binding.request_address().SerializeAsString(), remote.address().SerializeAsString());
    ASSERT_EQ(Receive(fd), remote.urma_instance_id());
    auto pool = manager.GetLocalSegmentInfo();
    ASSERT_NE(pool.first, 0u);
    {
        auto first = binding;
        if (segments == 2) {
            for (const auto &entry : remote.seg_infos()) {
                if (entry.seg().va() != binding.seg_va()) {
                    first.set_seg_va(entry.seg().va());
                }
            }
            ASSERT_NE(first.seg_va(), binding.seg_va());
        }
        std::shared_ptr<UrmaManager::BufferHandle> slot;
        ASSERT_PACKED_OK(manager.GetMemoryBufferHandle(slot, 4096));
        auto *target = static_cast<uint8_t *>(slot->GetPointer());
        std::memset(target, CANARY, 4096);
        std::vector<NativeReadSpan> probes;
        for (size_t i = 0; i < urma_read::CHAIN; ++i) {
            probes.push_back({ first, i * 2, 1, remote.urma_instance_id() });
        }
        probes.push_back({ binding, 1000, 1, remote.urma_instance_id() });
        NativeReadStats stats;
        auto rc = UrmaReadRanges(probes, pool.first, pool.second, reinterpret_cast<uint64_t>(target), 4096,
                                 stats, [] { return 2500; });
        ASSERT_EQ(rc.GetCode(), K_URMA_NEED_CONNECT);
        ASSERT_EQ(stats.posts, 0u);
        ASSERT_EQ(stats.wrs, 0u);
        ASSERT_TRUE(stats.drained);
        ASSERT_EQ(target[0], CANARY);
    }
    if (manager.PackedRailCount() > 1) {
        auto truncated = reply;
        truncated.mutable_hand_shake()->clear_packed_rails();
        ASSERT_EQ(FinalizeOutboundConnection(truncated).GetCode(), K_NOT_SUPPORTED);
    }
    ASSERT_PACKED_OK(FinalizeOutboundConnection(reply));
    for (uint64_t step = 0; step < 3; ++step) {
        std::shared_ptr<UrmaManager::BufferHandle> slot;
        ASSERT_PACKED_OK(manager.GetMemoryBufferHandle(slot, 4096));
        auto *target = static_cast<uint8_t *>(slot->GetPointer());
        std::memset(target, CANARY, 4096);
        std::vector<NativeReadSpan> ranges{ { binding, 576 * step, 576, remote.urma_instance_id() },
                                           { binding, 36864 + 8 * step, 8, remote.urma_instance_id() } };
        NativeReadStats stats;
        ASSERT_PACKED_OK(UrmaReadRanges(ranges, pool.first, pool.second, reinterpret_cast<uint64_t>(target), 584,
                                        stats, [] { return 2500; }));
        ASSERT_EQ(stats.bytes, 584u);
        ASSERT_EQ(stats.wrs, 2u);
        ASSERT_EQ(stats.completed, 2u);
        ASSERT_EQ(stats.posts, 1u);
        ASSERT_EQ(stats.rails, 1u);
        ASSERT_TRUE(stats.drained);
        for (size_t i = 0; i < 584; ++i) {
            size_t from = i < 576 ? 576 * step + i : 36864 + 8 * step + i - 576;
            ASSERT_EQ(target[i], static_cast<uint8_t>(from + 3));
        }
        ASSERT_EQ(target[584], CANARY);
    }
    if (manager.PackedRailCount() > 1) {
        constexpr size_t count = 32768;
        std::shared_ptr<UrmaManager::BufferHandle> slot;
        ASSERT_PACKED_OK(manager.GetMemoryBufferHandle(slot, count));
        auto *target = static_cast<uint8_t *>(slot->GetPointer());
        std::memset(target, CANARY, count);
        std::vector<NativeReadSpan> spans{ { binding, 0, count, remote.urma_instance_id() } };
        ASSERT_PACKED_OK(CheckNativeReadImports(spans));
        NativeReadStats stats;
        ASSERT_PACKED_OK(UrmaReadRanges(spans, pool.first, pool.second, reinterpret_cast<uint64_t>(target), count,
                                        stats, [] { return 2500; }));
        ASSERT_EQ(stats.rails, RAILS);
        ASSERT_EQ(stats.railBytes[0], count / 2);
        ASSERT_EQ(stats.railBytes[1], count / 2);
        ASSERT_TRUE(stats.drained);
        for (size_t i = 0; i < count; ++i) {
            ASSERT_EQ(target[i], static_cast<uint8_t>(i + 3));
        }
    }
    ASSERT_TRUE(Send(fd, "read"));
}

void ExportToClient(int fd, uint8_t *window, size_t size)
{
    constexpr size_t header = 128;
    for (size_t i = 0; i < size - header; ++i) {
        window[header + i] = static_cast<uint8_t>(i + 3);
    }
    UrmaHandshakeReqPb req;
    ASSERT_TRUE(req.ParseFromString(Receive(fd)));
    UrmaHandshakeRspPb reply;
    ASSERT_FALSE(req.client_id().empty());
    ASSERT_PACKED_OK(ExchangeJfr(req, reply));
    ASSERT_TRUE(Send(fd, reply.SerializeAsString()));
    UrmaRemoteAddrPb binding;
    binding.set_seg_va(reinterpret_cast<uint64_t>(window));
    binding.set_seg_data_offset(header);
    binding.mutable_request_address()->set_host(HOST);
    binding.mutable_request_address()->set_port(SOURCE_PORT);
    std::string instance;
    ASSERT_PACKED_OK(GetLocalTransportInstanceId(instance));
    ASSERT_TRUE(Send(fd, binding.SerializeAsString()));
    ASSERT_TRUE(Send(fd, instance));
    ASSERT_EQ(Receive(fd), "read");
}

void RunPeer(int socketFd, bool source)
{
    timeval timeout{ 10, 0 };
    ASSERT_EQ(setsockopt(socketFd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)), 0);
    ASSERT_EQ(setenv("DS_HISPARSE_UDMA_RAILS", "udma2:0,udma5:0", 1), 0);
    ASSERT_EQ(setenv("DS_NATIVE_READ_CHAIN", "32", 1), 0);
    ASSERT_EQ(setenv("DS_NATIVE_READ_STRIPE_BYTES", "16384", 1), 0);
    FLAGS_enable_urma = true;
    FLAGS_urma_send_jetty_lane_pool_size = 4;
    InitRequestContext();
    ScopedRequestContext context;
    GetRequestContext()->reqTimeoutDuration.Init(20000);
    const bool clientTest = std::getenv("DS_MOCK_NATIVE_CLIENT") != nullptr;
    auto &manager = UrmaManager::Instance();
    if (clientTest && !source) {
        ASSERT_EQ(setenv("DS_UB_DEV_NAME", "udma2", 1), 0);
        const bool multi = std::strcmp(std::getenv("DS_MOCK_NATIVE_CLIENT"), "2") == 0;
        ASSERT_EQ(setenv("DS_HISPARSE_CLIENT_UDMA_RAILS", multi ? "udma2:0,udma5:0" : "", 1), 0);
        UrmaManager::SetClientUrmaConfig(FastTransportMode::UB, 64UL << 20);
        ASSERT_PACKED_OK(InitializeFastTransportManager(HostPort(HOST, TARGET_PORT)));
        ASSERT_EQ(manager.PackedRailCount(), multi ? RAILS : 1u);
        ASSERT_NO_FATAL_FAILURE(ReadAsClient(manager, socketFd, 1));
        ASSERT_NO_FATAL_FAILURE(ReadAsClient(manager, socketFd, 2));
        return;
    }
    ASSERT_PACKED_OK(manager.Init(HostPort(HOST, source ? SOURCE_PORT : TARGET_PORT)));
    ASSERT_EQ(manager.PackedRailCount(), RAILS);
    const size_t size = 16 * getpagesize();
    // Both registrations must outlive the singleton, including any deferred provider cleanup.
    auto *window =
        static_cast<uint8_t *>(mmap(nullptr, size, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0));
    ASSERT_NE(window, MAP_FAILED);
    ASSERT_PACKED_OK(manager.RegisterSegment(reinterpret_cast<uint64_t>(window), size));
    std::memset(window, CANARY, size);
    if (clientTest) {
        ASSERT_NO_FATAL_FAILURE(ExportToClient(socketFd, window, size));
        auto *next = static_cast<uint8_t *>(mmap(nullptr, size, PROT_READ | PROT_WRITE,
                                                MAP_PRIVATE | MAP_ANONYMOUS, -1, 0));
        ASSERT_NE(next, MAP_FAILED);
        ASSERT_PACKED_OK(manager.RegisterSegment(reinterpret_cast<uint64_t>(next), size));
        ASSERT_NO_FATAL_FAILURE(ExportToClient(socketFd, next, size));
        const auto key = ClientKey::Intern("native-read-client");
        const bool multi = std::strcmp(std::getenv("DS_MOCK_NATIVE_CLIENT"), "2") == 0;
        ASSERT_EQ(manager.PackedRail(1).HasRemoteClient(key), multi);
        ASSERT_PACKED_OK(manager.RemoveRemoteClient(key));
        ASSERT_FALSE(manager.PackedRail(1).HasRemoteClient(key));
        return;
    }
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

// The client and the worker use incompatible singleton configurations. Start a fresh client process.
void RunClientRead(const char *count)
{
    char path[] = "/proc/self/exe";
    char filter[] = "--gtest_filter=UrmaPackedLoopbackTest.IndependentWorkers";
    char output[] = "--gtest_output=";
    char *args[] = { path, filter, output, nullptr };
    pid_t pid;
    ASSERT_EQ(setenv("DS_MOCK_NATIVE_CLIENT", count, 1), 0);
    const auto rc = posix_spawn(&pid, path, nullptr, nullptr, args, environ);
    unsetenv("DS_MOCK_NATIVE_CLIENT");
    ASSERT_EQ(rc, 0);
    int status = 0;
    ASSERT_EQ(waitpid(pid, &status, 0), pid);
    ASSERT_TRUE(WIFEXITED(status));
    ASSERT_EQ(WEXITSTATUS(status), 0);
}

TEST(UrmaPackedLoopbackTest, ClientReadsFromWorker)
{
    ASSERT_NO_FATAL_FAILURE(RunClientRead("1"));
}

TEST(UrmaPackedLoopbackTest, ClientReadsFromBothRails)
{
    ASSERT_NO_FATAL_FAILURE(RunClientRead("2"));
}

#undef ASSERT_PACKED_OK
}  // namespace
}  // namespace datasystem
