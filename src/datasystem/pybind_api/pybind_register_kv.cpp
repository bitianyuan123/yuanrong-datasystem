/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2022. All rights reserved.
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
 * Description: Register function to python.
 */
#include <chrono>
#include <cstring>
#include <limits>
#include <map>
#include <memory>
#include <tuple>
#include <unordered_set>
#include <utility>
#include <vector>

#include <pybind11/numpy.h>

#include "datasystem/kv_client.h"
#include "datasystem/client/mmap_manager/shm_mmap_table_entry.h"
#include "datasystem/common/object_cache/native_row_index.h"
#include "datasystem/common/object_cache/native_seal_batch.h"
#include "datasystem/common/object_cache/native_row_pipeline.h"
#include "datasystem/client/object_cache/object_client_impl.h"
#include "datasystem/common/log/log.h"
#include "datasystem/common/log/access_recorder.h"
#include "datasystem/common/log/trace.h"
#include "datasystem/common/util/raii.h"
#include "datasystem/pybind_api/pybind_register.h"
#include "datasystem/utils/connection.h"

using datasystem::ConnectOptions;
using datasystem::object_cache::ObjectClientImpl;
using datasystem::object_cache::FullParam;
namespace datasystem {
namespace {
constexpr size_t MAX_IMMUTABLE_BATCH_SIZE = 256;

Status SetImmutableEntry(ObjectClientImpl &client, const std::string &key, const py::buffer_info &info, WriteMode mode,
                         const HostPort &owner, const std::unordered_set<std::string> &dependencies,
                         object_cache::CommitGrantTarget *grant = nullptr, bool *created = nullptr)
{
    TraceGuard traceGuard = Trace::Instance().SetRequestTraceUUID();
    StringView bytes(reinterpret_cast<const char *>(info.ptr), info.size);
    auto access = AccessRecorder::Object(AccessRecorderKey::DS_KV_CLIENT_SET);
    auto rc = client.SetImmutableOnWorker(key, bytes, mode, owner, dependencies, grant, created);
    access.ObjectKeyRef(key).WriteModeProvider([mode] { return static_cast<int>(mode); })
        .Existence(static_cast<int>(ExistenceOpt::NX)).Result(rc).DataSize(info.size).Record();
    return rc;
}

std::vector<py::buffer_info> ImmutableBuffers(const std::vector<std::string> &keys,
                                               const std::vector<py::buffer> &values)
{
    if (keys.empty() || keys.size() > MAX_IMMUTABLE_BATCH_SIZE || keys.size() != values.size()) {
        throw py::value_error("Invalid fixed-owner immutable batch size");
    }
    std::vector<py::buffer_info> buffers;
    buffers.reserve(values.size());
    for (const auto &value : values) {
        auto info = value.request();
        if (info.ndim != 1 || info.itemsize != 1 || info.strides.front() != 1 || info.size == 0) {
            throw py::value_error("SetImmutableBatch requires nonempty contiguous bytes");
        }
        buffers.emplace_back(std::move(info));
    }
    return buffers;
}

std::vector<std::pair<Status, bool>> SetImmutableBatchAndBind(
    ObjectClientImpl &client, const std::vector<std::string> &keys, const std::vector<py::buffer> &values,
    const std::string &host, int port, const std::string &group)
{
    auto buffers = ImmutableBuffers(keys, values);
    std::vector<std::pair<Status, bool>> results;
    results.reserve(keys.size());
    const HostPort owner(host, port);
    py::gil_scoped_release release;
    for (size_t i = 0; i < keys.size(); ++i) {
        object_cache::CommitGrantTarget grant{ group };
        auto rc = SetImmutableEntry(client, keys[i], buffers[i], WriteMode::NONE_L2_CACHE, owner, {}, &grant);
        results.emplace_back(std::move(rc), grant.installed);
    }
    return results;
}

std::vector<std::tuple<Status, bool, bool>> WriteConfirmedEntries(
    ObjectClientImpl &client, const std::vector<std::string> &keys, const std::vector<py::buffer> &values,
    WriteMode mode, const std::string &host, int port, const std::vector<std::string> &groups,
    native_rows::SealWriters *writers)
{
    if (groups.size() != keys.size()) {
        throw py::value_error("One grant group per immutable key is required");
    }
    auto buffers = ImmutableBuffers(keys, values);
    for (const auto &buffer : buffers) {
        if (!buffer.readonly) {
            throw py::value_error("SetImmutableBatchConfirmed requires read-only buffers");
        }
    }
    std::vector<std::tuple<Status, bool, bool>> results(keys.size());
    const HostPort owner(host, port);
    py::gil_scoped_release release;
    auto write = [&](size_t i) {
        const auto &group = groups[i];
        object_cache::CommitGrantTarget grant{ group };
        bool created = false;
        auto rc = SetImmutableEntry(client, keys[i], buffers[i], mode, owner, {}, group.empty() ? nullptr : &grant,
                                    &created);
        results[i] = std::make_tuple(std::move(rc), created, grant.installed);
    };
    if (writers != nullptr) {
        writers->Run(keys.size(), write);
    } else {
        for (size_t i = 0; i < keys.size(); ++i) {
            write(i);
        }
    }
    return results;
}

std::vector<std::tuple<Status, bool, bool>> SetImmutableBatchConfirmedGroups(
    ObjectClientImpl &client, const std::vector<std::string> &keys, const std::vector<py::buffer> &values,
    WriteMode mode, const std::string &host, int port, const std::vector<std::string> &groups)
{
    return WriteConfirmedEntries(client, keys, values, mode, host, port, groups, nullptr);
}

using SealResult = std::tuple<Status, bool, bool, bool, uint64_t, uint64_t>;

std::vector<SealResult> SetImmutableSealPairs(
    ObjectClientImpl &client, const std::vector<std::string> &keys, const std::vector<py::buffer> &values,
    const std::vector<std::string> &receipts, const std::vector<py::buffer> &records, const std::string &host,
    int port, const std::vector<std::string> &groups, native_rows::SealWriters &writers, bool profile)
{
    const auto n = keys.size();
    std::unordered_set<std::string> distinct(keys.begin(), keys.end());
    distinct.insert(receipts.begin(), receipts.end());
    if (receipts.size() != n || groups.size() != n || distinct.size() != 2 * n) {
        throw py::value_error("Expected one distinct receipt and one grant group per object");
    }
    auto data = ImmutableBuffers(keys, values);
    auto meta = ImmutableBuffers(receipts, records);
    for (size_t i = 0; i < n; ++i) {
        if (!data[i].readonly || !meta[i].readonly) {
            throw py::value_error("Expected frozen objects and receipts");
        }
    }
    std::vector<SealResult> results(n);
    const HostPort owner(host, port);
    py::gil_scoped_release release;
    auto timestamp = [profile]() -> uint64_t {
        using namespace std::chrono;
        return profile ? duration_cast<nanoseconds>(steady_clock::now().time_since_epoch()).count() : 0;
    };
    writers.Run(n, [&](size_t i) {
        object_cache::CommitGrantTarget grant{ groups[i] };
        bool created = false;
        bool confirmed = false;
        const auto start = timestamp();
        auto rc = SetImmutableEntry(client, keys[i], data[i], WriteMode::NONE_L2_CACHE, owner, {},
                                    groups[i].empty() ? nullptr : &grant, &created);
        const auto end = timestamp();
        // Only an unambiguous first creation may bypass reconciliation on the owner.
        if (rc.IsOk() && created) {
            rc = SetImmutableEntry(client, receipts[i], meta[i], WriteMode::NONE_L2_CACHE, owner, {}, nullptr,
                                   &confirmed);
        }
        results[i] = std::make_tuple(std::move(rc), created, grant.installed, confirmed, end - start, timestamp() - end);
    });
    return results;
}

std::vector<std::tuple<Status, bool, bool>> SetImmutableBatchConfirmedParallel(
    ObjectClientImpl &client, const std::vector<std::string> &keys, const std::vector<py::buffer> &values,
    WriteMode mode, const std::string &host, int port, const std::vector<std::string> &groups,
    native_rows::SealWriters &writers)
{
    if (mode != WriteMode::NONE_L2_CACHE || keys.size() > MAX_IMMUTABLE_BATCH_SIZE
        || std::unordered_set<std::string>(keys.begin(), keys.end()).size() != keys.size()) {
        throw py::value_error("Parallel immutable writes require distinct in-memory keys");
    }
    return WriteConfirmedEntries(client, keys, values, mode, host, port, groups, &writers);
}

std::vector<std::tuple<Status, bool, bool>> SetImmutableBatchConfirmed(
    ObjectClientImpl &client, const std::vector<std::string> &keys, const std::vector<py::buffer> &values,
    WriteMode mode, const std::string &host, int port, const std::string &group)
{
    return SetImmutableBatchConfirmedGroups(client, keys, values, mode, host, port,
                                            std::vector<std::string>(keys.size(), group));
}

std::vector<Status> SetImmutableBatch(ObjectClientImpl &client, const std::vector<std::string> &keys,
                                      const std::vector<py::buffer> &values, WriteMode mode, const std::string &host,
                                      int port)
{
    auto buffers = ImmutableBuffers(keys, values);
    std::vector<Status> results;
    results.reserve(keys.size());
    const HostPort owner(host, port);
    py::gil_scoped_release release;
    for (size_t i = 0; i < keys.size(); ++i) {
        results.emplace_back(SetImmutableEntry(client, keys[i], buffers[i], mode, owner, {}));
    }
    return results;
}

constexpr char K_MSETTX_DEPRECATED_MSG[] = "MSetTx is a deprecated API and is no longer supported.";

ConnectOptions BuildKvConnectOptions(const std::string &host, int32_t port, int32_t connectTimeoutMs,
                                     const std::string &token, const std::string &clientPublicKey,
                                     const std::string &clientPrivateKey, const std::string &serverPublicKey,
                                     const std::string &accessKey, const std::string &secretKey,
                                     const std::string &tenantId, bool enableLocalCache,
                                     DataPlacementPolicy dataPlacementPolicy, int32_t reqTimeoutMs,
                                     uint64_t fastTransportMemSize,
                                     std::shared_ptr<IServiceDiscovery> serviceDiscovery,
                                     std::vector<ClientTransportProtocol> transportProtocols)
{
    return ConnectOptions{ .host = host,
                           .port = port,
                           .connectTimeoutMs = connectTimeoutMs,
                           .requestTimeoutMs = reqTimeoutMs,
                           .token = token,
                           .clientPublicKey = clientPublicKey,
                           .clientPrivateKey = clientPrivateKey,
                           .serverPublicKey = serverPublicKey,
                           .accessKey = accessKey,
                           .secretKey = secretKey,
                           .tenantId = tenantId,
                           .enableLocalCache = enableLocalCache,
                           .dataPlacementPolicy = dataPlacementPolicy,
                           .serviceDiscovery = serviceDiscovery,
                           .fastTransportMemSize = fastTransportMemSize,
                           .transportProtocols = std::move(transportProtocols) };
}
}  // namespace

struct ShmMappingGuard {
    std::shared_ptr<client::ShmMmapTableEntry> mapping;
};

class StateValueBuffer;
struct MemoryView {
    const uint8_t *ptr;
    int64_t size;
};
class ReadOnlyMemoryViewBuffer {
public:
    explicit ReadOnlyMemoryViewBuffer(std::shared_ptr<StateValueBuffer> valueBuffer, MemoryView memoryView,
                                      bool withLatch)
        : valBuffer_(std::move(valueBuffer)), memoryView_(memoryView), withLatch_(withLatch)
    {
    }

    ~ReadOnlyMemoryViewBuffer();

    py::tuple ShmRegion(const py::buffer &view) const;

    /**
     * @brief Get a immutable data pointer, used in pybind.
     * @return A const uint8_t * to the data.
     */
    [[nodiscard]] const uint8_t *ImmutableData() const;

    /**
     * @brief Get the data size of the buffer, used in pybind.
     * @return The data size of the buffer.
     */
    [[nodiscard]] int64_t GetSize() const;

private:
    std::shared_ptr<StateValueBuffer> valBuffer_;
    MemoryView memoryView_;
    bool withLatch_;
};

class StateValueBuffer : public std::enable_shared_from_this<StateValueBuffer> {
public:
    explicit StateValueBuffer(std::shared_ptr<Buffer> buffer) : buffer_(std::move(buffer))
    {
    }

    ~StateValueBuffer() = default;

    /**
     * @brief Get a read only memory view buffer, which relates to python memoryview.
     * @param[in] withLatch Whether acquiring the latch before buffer getting.
     * @param[in] timeoutSeconds Try-lock timeoutSeconds in seconds, default value is 60 seconds.
     * @return A read only memory view buffer.
     */
    std::shared_ptr<ReadOnlyMemoryViewBuffer> ImmutableData(bool withLatch = false,
                                                            uint64_t timeoutSeconds = 60 /* default is 60s */);

    /**
     * @brief A Read lock is executed on the memory to protect the memory from concurrent writes (allow concurrent
     * reads).
     * @param[in] timeoutSeconds Try-lock timeoutSeconds in seconds, default value is 60 seconds.
     * @return Status of the result.
     */
    Status RLatch(uint64_t timeoutSeconds = 60 /* default is 60s */);

    /**
     * @brief Unlock the read latch on memory.
     * @return Status of the result.
     */
    Status UnRLatch();

    /**
     * @brief Get the data size of the buffer, used in pybind.
     * @return The data size of the buffer.
     */
    [[nodiscard]] int64_t GetSize() const;

    std::shared_ptr<Buffer> GetBuffer() {return buffer_;}
    uint8_t* MutableData(){ return static_cast<uint8_t*>(const_cast<void*>(buffer_->ImmutableData())); }

private:
    std::shared_ptr<Buffer> buffer_;
};

ReadOnlyMemoryViewBuffer::~ReadOnlyMemoryViewBuffer()
{
    if (withLatch_) {
        // UnLatch Error only on worker crash, buffer becoming deprecated, no need to unlatch anymore.
        (void)valBuffer_->UnRLatch();
    }
}

py::tuple ReadOnlyMemoryViewBuffer::ShmRegion(const py::buffer &view) const
{
    auto bytes = view.request();
    if (!bytes.readonly || bytes.ndim != 1 || bytes.itemsize != 1 || bytes.strides.front() != 1
        || bytes.ptr != memoryView_.ptr || bytes.size <= 0 || bytes.size != memoryView_.size) {
        throw py::value_error("Expected the entire immutable payload");
    }
    auto entry = ObjectClientImpl::GetReadMapping(*valBuffer_->GetBuffer(), memoryView_.ptr, memoryView_.size);
    auto mapping = std::dynamic_pointer_cast<client::ShmMmapTableEntry>(entry);
    if (!mapping || !mapping->Pointer()) {
        throw py::value_error("Read lease is not backed by a shared mapping");
    }
    auto base = reinterpret_cast<uintptr_t>(mapping->Pointer());
    auto size = mapping->GetMmapSize();
    auto data = reinterpret_cast<uintptr_t>(memoryView_.ptr);
    if (size > std::numeric_limits<uintptr_t>::max() - base || data < base || data - base >= size
        || static_cast<uint64_t>(memoryView_.size) > size - (data - base)) {
        throw py::value_error("Payload outside shared mapping");
    }
    return py::make_tuple(base, size, data - base, ShmMappingGuard{ std::move(mapping) });
}

const uint8_t *ReadOnlyMemoryViewBuffer::ImmutableData() const
{
    return memoryView_.ptr;
}

int64_t ReadOnlyMemoryViewBuffer::GetSize() const
{
    return memoryView_.size;
}

std::shared_ptr<ReadOnlyMemoryViewBuffer> StateValueBuffer::ImmutableData(bool withLatch, uint64_t timeoutSeconds)
{
    if (withLatch) {
        auto status = buffer_->RLatch(timeoutSeconds);
        if (status.IsError()) {
            return nullptr;
        }
    }
    return std::make_shared<ReadOnlyMemoryViewBuffer>(
        shared_from_this(),
        MemoryView{ .ptr = static_cast<const uint8_t *>(buffer_->ImmutableData()), .size = buffer_->GetSize() },
        withLatch);
}

Status StateValueBuffer::RLatch(uint64_t timeoutSeconds)
{
    return buffer_->RLatch(timeoutSeconds);
}

Status StateValueBuffer::UnRLatch()
{
    return buffer_->UnRLatch();
}

int64_t StateValueBuffer::GetSize() const
{
    return buffer_->GetSize();
}

namespace {
using ByteInterval = std::tuple<std::string, uint64_t, uint64_t>;

struct NativeRegion {
    uintptr_t base;
    uint64_t length;
    std::shared_ptr<void> mapping;
};

struct NativeReadPage {
    std::shared_ptr<object_cache::native_read::Window> window;
    const uint8_t *data;
    uint64_t size;

    py::tuple Region(const py::buffer &view) const
    {
        auto info = view.request();
        if (!info.readonly || info.ndim != 1 || info.itemsize != 1 || info.strides.front() != 1
            || info.ptr != data || info.size != static_cast<int64_t>(size)) {
            throw py::value_error("Expected one complete native interval group");
        }
        return py::make_tuple(window->base, window->length, reinterpret_cast<uintptr_t>(data) - window->base,
                              NativeRegion{ window->base, window->length, window->mapping });
    }
};

using NativeResult = std::pair<Status, std::vector<std::shared_ptr<NativeReadPage>>>;
using NativeGroup = std::tuple<std::string, uint64_t, py::tuple>;
using NativeRange = object_cache::ReadRangeParam;

NativeResult ReadNativeParams(ObjectClientImpl &client, const std::string &mode, const std::vector<NativeRange> &params)
{
    TraceGuard traceGuard = Trace::Instance().SetRequestTraceUUID();
    auto window = std::make_shared<object_cache::native_read::Window>();
    auto rc = client.ReadNativeIntervals(mode, params, *window);
    std::vector<std::shared_ptr<NativeReadPage>> pages;
    if (rc.IsOk()) {
        auto *data = window->data;
        pages.reserve(window->sizes.size());
        for (auto size : window->sizes) {
            pages.emplace_back(std::make_shared<NativeReadPage>(NativeReadPage{ window, data, size }));
            data += size;
        }
    }
    return { rc, std::move(pages) };
}

NativeResult NativeIntervals(ObjectClientImpl &client, const std::string &mode,
                             const std::vector<ByteInterval> &intervals)
{
    std::vector<NativeRange> params;
    params.reserve(intervals.size());
    for (const auto &[key, offset, size] : intervals) {
        params.push_back({ key, offset, size });
    }
    return ReadNativeParams(client, mode, params);
}

uint64_t NativeUInt64(PyObject *value)
{
    if (!PyLong_CheckExact(value)) {
        throw py::value_error("Expected a native interval integer");
    }
    auto number = PyLong_AsUnsignedLongLong(value);
    if (number == UINT64_MAX && PyErr_Occurred()) {
        PyErr_Clear();
        throw py::value_error("Native interval is outside uint64 range");
    }
    return number;
}

NativeResult NativeGroups(ObjectClientImpl &client, const std::string &mode, const std::vector<NativeGroup> &groups)
{
    constexpr size_t maxCount = 10000;
    constexpr uint64_t maxBytes = 64 * 1024 * 1024;
    size_t count = 0;
    for (const auto &group : groups) {
        const auto n = std::get<2>(group).size();
        if (n == 0 || n > 256 || n > maxCount - count) {
            throw py::value_error("Invalid native interval count");
        }
        count += n;
    }
    std::vector<NativeRange> params;
    params.reserve(count);
    struct GroupBounds {
        size_t endIndex;
        uint64_t bytes;
    };
    std::vector<GroupBounds> bounds;
    bounds.reserve(groups.size());
    uint64_t total = 0;
    for (const auto &group : groups) {
        const auto start = total;
        const auto limit = std::get<1>(group);
        uint64_t end = 0;
        for (py::handle range : std::get<2>(group)) {
            if (!PyTuple_CheckExact(range.ptr()) || PyTuple_GET_SIZE(range.ptr()) != 2) {
                throw py::value_error("Expected a native (offset, length) tuple");
            }
            const auto offset = NativeUInt64(PyTuple_GET_ITEM(range.ptr(), 0));
            const auto size = NativeUInt64(PyTuple_GET_ITEM(range.ptr(), 1));
            if (offset < end || offset > limit || size == 0 || size > limit - offset || size > maxBytes - total) {
                throw py::value_error("Invalid native interval order, bounds or byte budget");
            }
            total += size;
            end = offset + size;
            params.push_back({ {}, offset, size });
        }
        bounds.push_back({ params.size(), total - start });
    }
    py::gil_scoped_release release;
    size_t pos = 0;
    for (size_t i = 0; i < groups.size(); ++i) {
        while (pos < bounds[i].endIndex) {
            params[pos++].key = std::get<0>(groups[i]);
        }
    }
    auto result = ReadNativeParams(client, mode, params);
    if (result.first.IsOk()) {
        if (result.second.size() != bounds.size()) {
            throw std::runtime_error("Unexpected native group count");
        }
        for (size_t i = 0; i < bounds.size(); ++i) {
            if (result.second[i]->size != bounds[i].bytes) {
                throw std::runtime_error("Incomplete native interval group");
            }
        }
    }
    return result;
}

using NativeLayout = std::tuple<uint64_t, uint64_t, std::vector<native_rows::Segment>>;
using NativeSelection = native_rows::Selection;
using NativePlan = native_rows::Plan;

std::vector<native_rows::Row> CopyNativeRows(const py::buffer &input)
{
    static_assert(sizeof(native_rows::Row) == 3 * sizeof(int64_t));
    const auto info = input.request();
    if (info.ndim != 2 || info.shape[0] < 1 || info.shape[0] > static_cast<py::ssize_t>(native_rows::MAX_SPANS)
        || info.shape[1] != 3 || info.itemsize != 8 || (info.format != "l" && info.format != "q")
        || info.strides[0] != 24 || info.strides[1] != 8) {
        throw py::value_error("Expected contiguous native int64 rows [n, 3]");
    }
    std::vector<native_rows::Row> rows(info.shape[0]);
    std::memcpy(rows.data(), info.ptr, rows.size() * sizeof(native_rows::Row));
    return rows;
}

std::shared_ptr<NativeSelection> SelectNativeRows(ObjectClientImpl &, const py::buffer &input, uint64_t pageRows,
                                                   uint64_t capacity)
{
    auto rows = CopyNativeRows(input);
    py::gil_scoped_release release;
    return native_rows::Select(rows, pageRows, capacity);
}

native_rows::Layout RowLayout(const NativeLayout &layout)
{
    return { std::get<0>(layout), std::get<1>(layout), std::get<2>(layout) };
}

std::shared_ptr<NativePlan> PlanNativeRows(ObjectClientImpl &, const NativeSelection &selection,
                                           const std::vector<uint64_t> &lengths,
                                           const std::vector<native_rows::Slice> &slices, const NativeLayout &source,
                                           const NativeLayout &target, const std::vector<uint64_t> &bounds,
                                           std::vector<std::string> keys)
{
    if (keys.size() != lengths.size()) {
        throw std::invalid_argument("Invalid native row keys");
    }
    auto result = native_rows::Build(selection, lengths, slices, RowLayout(source), RowLayout(target), bounds);
    if (result) {
        result->keys = std::move(keys);
    }
    return result;
}

std::pair<Status, std::shared_ptr<NativeReadPage>> ReadNativeRows(
    ObjectClientImpl &client, const std::string &mode, const std::vector<std::string> &keys, const NativePlan &plan)
{
    if (&keys != &plan.keys && keys != plan.keys) {
        throw std::invalid_argument("Inconsistent native row parents");
    }
    TraceGuard traceGuard = Trace::Instance().SetRequestTraceUUID();
    auto window = std::make_shared<object_cache::native_read::Window>();
    Status rc;
    if (native_rows::CompactPlanEnabled()) {
        rc = client.ReadNativePlan(mode, plan, *window);
    } else {
        std::vector<NativeRange> params;
        params.reserve(plan.ranges.size());
        for (const auto &range : plan.ranges) {
            params.push_back({ keys.at(range.key), range.offset, range.length });
        }
        rc = client.ReadNativeIntervals(mode, params, *window);
    }
    if (!rc.IsOk()) {
        return { rc, nullptr };
    }
    if (!window->data || window->sizes != plan.sizes) {
        throw std::runtime_error("Incomplete native row window");
    }
    return { rc, std::make_shared<NativeReadPage>(NativeReadPage{ window, window->data, plan.size }) };
}

template <typename T>
void ExpandRowPairs(const py::buffer_info &info, std::vector<native_rows::Row> &rows)
{
    const auto *src = static_cast<const char *>(info.ptr);
    for (auto &row : rows) {
        T pair[2];
        std::memcpy(pair, src, sizeof(pair));
        row = { 0, pair[0], pair[1] };
        src += sizeof(pair);
    }
}

std::vector<native_rows::Row> CopyNativePairs(const py::buffer &input)
{
    const auto info = input.request();
    const bool narrow = info.itemsize == 4 && info.format == "i";
    const bool wide = info.itemsize == 8 && (info.format == "l" || info.format == "q");
    if ((!narrow && !wide) || info.ndim != 2 || info.shape[0] < 1
        || info.shape[0] > static_cast<py::ssize_t>(native_rows::MAX_SPANS) || info.shape[1] != 2
        || info.strides[0] != 2 * info.itemsize || info.strides[1] != info.itemsize) {
        throw py::value_error("Expected contiguous signed int32/int64 pairs [n, 2]");
    }
    std::vector<native_rows::Row> rows(info.shape[0]);
    if (narrow) {
        ExpandRowPairs<int32_t>(info, rows);
    } else {
        ExpandRowPairs<int64_t>(info, rows);
    }
    return rows;
}

bool NarrowPairs(const py::buffer_info &info)
{
    return info.itemsize == 4 && info.format == "i" && info.ndim == 2 && info.shape[1] == 2
           && info.shape[0] > 0 && info.shape[0] <= static_cast<py::ssize_t>(native_rows::MAX_SPANS)
           && info.strides[0] == 8 && info.strides[1] == 4;
}

native_rows::PairSnapshot SnapshotPairs(const py::buffer_info &info)
{
    const auto n = static_cast<size_t>(info.shape[0]);
    native_rows::PairSnapshot snapshot{ n, std::unique_ptr<int32_t[]>(new int32_t[2 * n]) };
    std::memcpy(snapshot.data.get(), info.ptr, 2 * n * sizeof(int32_t));
    return snapshot;
}

template <bool exact, bool pairs = false>
std::shared_ptr<native_rows::Indexed> PlanIndexedRows(
    ObjectClientImpl &, const std::shared_ptr<native_rows::Domain> &domain, const py::buffer &input,
    const native_rows::Tables &layers, const NativeLayout &source, const NativeLayout &target,
    const std::vector<uint64_t> &bounds, uint64_t capacity)
{
    auto policy = native_rows::ConfiguredRowPolicy();
    if (exact) {
        policy.gapBytes = 0;
    }
    auto &times = policy.times;
    const auto start = times.Now();
    if constexpr (pairs) {
        static const bool compact = [] {
            const auto *value = std::getenv("DS_NATIVE_READ_PAIR_SNAPSHOT");
            return value && std::string_view(value) == "1";
        }();
        if (compact) {
            auto info = input.request();
            if (NarrowPairs(info)) {
                auto snapshot = SnapshotPairs(info);
                const auto copied = times.Now();
                py::gil_scoped_release release;
                auto selected = native_rows::SelectRows(snapshot, std::get<0>(source), capacity,
                                                        native_rows::DensePlanEnabled());
                times.copy = copied - start;
                times.select = times.Now() - copied;
                return native_rows::Lookup(domain, *selected, layers, RowLayout(source), RowLayout(target),
                                           bounds, policy);
            }
        }
    }
    auto rows = pairs ? CopyNativePairs(input) : CopyNativeRows(input);
    const auto copied = times.Now();
    py::gil_scoped_release release;
    auto selected = native_rows::Select(rows, std::get<0>(source), capacity);
    times.copy = copied - start;
    times.select = times.Now() - copied;
    return native_rows::Lookup(domain, *selected, layers, RowLayout(source), RowLayout(target), bounds, policy);
}

std::pair<Status, std::shared_ptr<NativeReadPage>> ReadIndexedRows(
    ObjectClientImpl &client, const std::string &mode, native_rows::Indexed &index)
{
    return ReadNativeRows(client, mode, index.plan->keys, *index.plan);
}

using AcquiredPairs = std::tuple<std::shared_ptr<native_rows::Indexed>, Status,
                                 std::shared_ptr<NativeReadPage>, uint64_t>;

using IndexVersions = std::vector<std::pair<const native_rows::Table *, uint64_t>>;

AcquiredPairs ExecuteIndexedPairs(ObjectClientImpl &client, const std::shared_ptr<native_rows::Domain> &domain,
                                  const native_rows::PairSnapshot &rows, const native_rows::Tables &layers,
                                  const NativeLayout &source, const NativeLayout &target,
                                  const std::vector<uint64_t> &bounds, uint64_t capacity, uint64_t reserved,
                                  uint64_t copyNs, const IndexVersions &versions = {})
{
    auto policy = native_rows::ConfiguredRowPolicy();
    auto &times = policy.times;
    const auto copied = times.Now();
    auto selected = native_rows::SelectRows(rows, std::get<0>(source), capacity, native_rows::DensePlanEnabled());
    times.copy = copyNs;
    times.select = times.Now() - copied;
    auto batch = native_rows::Lookup(domain, *selected, layers, RowLayout(source), RowLayout(target), bounds, policy);
    for (const auto &[table, revision] : versions) {
        if (table->Revision() != revision) {
            throw std::runtime_error("Indexed table changed before asynchronous READ");
        }
    }
    if (!batch || !batch->tails.empty() || batch->plan->size != reserved || batch->count != rows.size()) {
        return {};
    }
    const auto begin = std::chrono::steady_clock::now();
    auto result = ReadIndexedRows(client, "client", *batch);
    const auto elapsed = std::chrono::steady_clock::now() - begin;
    return { std::move(batch), std::move(result.first), std::move(result.second),
             std::chrono::duration_cast<std::chrono::nanoseconds>(elapsed).count() };
}

AcquiredPairs AcquireIndexedPairs(ObjectClientImpl &client, const std::shared_ptr<native_rows::Domain> &domain,
                                  const py::buffer &input, const native_rows::Tables &layers,
                                  const NativeLayout &source, const NativeLayout &target,
                                  const std::vector<uint64_t> &bounds, uint64_t capacity, uint64_t reserved)
{
    auto info = input.request();
    if (!NarrowPairs(info) || !domain || !domain->clientIndex || layers.size() != 1 || !reserved) {
        return {};
    }
    auto policy = native_rows::ConfiguredRowPolicy();
    auto &times = policy.times;
    const auto start = times.Now();
    auto rows = SnapshotPairs(info);
    const auto copied = times.Now();
    py::gil_scoped_release release;
    return ExecuteIndexedPairs(client, domain, rows, layers, source, target, bounds, capacity, reserved, copied - start);
}

uint64_t RowClock(clockid_t id)
{
    timespec value{};
    clock_gettime(id, &value);
    return static_cast<uint64_t>(value.tv_sec) * 1000000000ULL + value.tv_nsec;
}

struct RowReadResult {
    AcquiredPairs data;
    uint64_t start = 0;
    uint64_t end = 0;
    uint64_t cpu = 0;
};

class RowTicket final {
public:
    RowTicket(std::shared_ptr<native_rows::ReadLane> lane, native_rows::LaneFuture<RowReadResult> pending)
        : lane_(std::move(lane)), pending_(std::move(pending)) {}
    RowTicket(const RowTicket &) = delete;
    RowTicket &operator=(const RowTicket &) = delete;

    ~RowTicket()
    {
        if (pending_.valid()) {
            pending_.wait();
        }
        if (retiring_.valid()) {
            retiring_.wait();
        }
    }

    auto Wait()
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (!pending_.valid()) {
            throw std::logic_error("Native read ticket already consumed");
        }
        result_ = pending_.get();
        return std::make_tuple(result_.data, result_.start, result_.end, result_.cpu);
    }

    void Retire(bool owner)
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (pending_.valid()) {
            result_ = pending_.get();
        }
        if (!std::get<0>(result_.data)) {
            return;
        }
        auto dispose = [batch = std::move(std::get<0>(result_.data)),
                        page = std::move(std::get<2>(result_.data))]() mutable {
            const auto start = RowClock(CLOCK_MONOTONIC);
            batch->Release();
            const auto unpinned = RowClock(CLOCK_MONOTONIC);
            batch.reset();
            page.reset();
            return std::make_pair(unpinned - start, RowClock(CLOCK_MONOTONIC) - unpinned);
        };
        if (owner) {
            retiring_ = lane_->PostTicket(std::move(dispose), true);
        } else {
            times_ = dispose();
        }
    }

    bool Ready()
    {
        std::unique_lock<std::mutex> lock(mutex_, std::try_to_lock);
        return lock && pending_.valid() && pending_.Ready();
    }

    bool RetireReady()
    {
        std::unique_lock<std::mutex> lock(mutex_, std::try_to_lock);
        return lock && !pending_.valid()
               && (!retiring_.valid() || retiring_.Ready());
    }

    std::pair<uint64_t, uint64_t> Drain()
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (retiring_.valid()) {
            times_ = retiring_.get();
        }
        return times_;
    }

private:
    std::shared_ptr<native_rows::ReadLane> lane_;
    native_rows::LaneFuture<RowReadResult> pending_;
    RowReadResult result_;
    native_rows::LaneFuture<std::pair<uint64_t, uint64_t>> retiring_;
    std::pair<uint64_t, uint64_t> times_{};
    std::mutex mutex_;
};

std::unique_ptr<RowTicket> SubmitIndexedPairs(
    std::shared_ptr<ObjectClientImpl> client, native_rows::ReadLanes &lanes,
    std::shared_ptr<native_rows::Domain> domain, const py::buffer &input, native_rows::Tables layers,
    NativeLayout source, NativeLayout target, std::vector<uint64_t> bounds, uint64_t capacity, uint64_t reserved)
{
    auto info = input.request();
    if (!NarrowPairs(info) || !domain || !domain->clientIndex || layers.size() != 1 || !reserved) {
        return nullptr;
    }
    IndexVersions versions;
    versions.reserve(layers.front().size());
    for (const auto &entry : layers.front()) {
        if (!entry.second || entry.second->domain != domain) {
            return nullptr;
        }
        versions.emplace_back(entry.second.get(), entry.second->Revision());
    }
    auto lane = lanes.Next();
    auto pairs = SnapshotPairs(info);
    py::gil_scoped_release release;
    auto work = [client = std::move(client), rows = std::move(pairs), domain = std::move(domain),
                 layers = std::move(layers), source = std::move(source), target = std::move(target),
                 bounds = std::move(bounds), versions = std::move(versions), capacity, reserved]() mutable {
        RowReadResult result;
        result.start = RowClock(CLOCK_MONOTONIC);
        const auto cpu = RowClock(CLOCK_THREAD_CPUTIME_ID);
        result.data = ExecuteIndexedPairs(*client, domain, rows, layers, source, target, bounds, capacity, reserved, 0, versions);
        result.cpu = RowClock(CLOCK_THREAD_CPUTIME_ID) - cpu;
        result.end = RowClock(CLOCK_MONOTONIC);
        return result;
    };
    auto pending = lane->PostTicket(std::move(work));
    try {
        return std::make_unique<RowTicket>(std::move(lane), std::move(pending));
    } catch (...) {
        if (pending.valid()) {
            pending.wait();
        }
        throw;
    }
}

template <bool packed>
std::pair<Status, std::vector<std::shared_ptr<StateValueBuffer>>> ReadIntervals(
    ObjectClientImpl &client, const std::vector<ByteInterval> &intervals)
{
    TraceGuard traceGuard = Trace::Instance().SetRequestTraceUUID();
    std::vector<object_cache::ReadRangeParam> params;
    params.reserve(intervals.size());
    std::unordered_set<std::string> seen;
    for (const auto &[key, offset, size] : intervals) {
        if (size == 0 || offset > std::numeric_limits<uint64_t>::max() - size
            || (!packed && !seen.emplace(key).second)) {
            throw py::value_error("Invalid byte range or duplicate key in native interval batch");
        }
        params.push_back({ key, offset, size });
    }
    std::vector<Optional<Buffer>> buffers;
    std::vector<std::shared_ptr<StateValueBuffer>> result;
    uint64_t totalSize = 0;
    auto access = AccessRecorder::Object(AccessRecorderKey::DS_KV_CLIENT_GET);
    auto rc = packed ? client.ReadPackedIntervals(params, buffers) : client.Read(params, buffers);
    if (rc.IsOk()) {
        result.reserve(buffers.size());
        for (auto &buffer : buffers) {
            if (!buffer) {
                result.emplace_back(nullptr);
                continue;
            }
            totalSize += buffer.value().GetSize();
            result.emplace_back(std::make_shared<StateValueBuffer>(std::make_shared<Buffer>(std::move(buffer.value()))));
        }
    }
    access.Result(rc).DataSize(totalSize).Record();
    return std::make_pair(rc, std::move(result));
}
}  // namespace

PybindDefineRegisterer g_pybind_define_f_StateValueBuffer(
    "StateValueBuffer", PRIORITY_LOW, ([](const py::module *m) {
        (void)py::class_<StateValueBuffer, std::shared_ptr<StateValueBuffer>>(*m, "StateValueBuffer")
            .def("ImmutableData",
                 [](StateValueBuffer &stateValBuffer, bool withLatch = false, uint64_t timeoutSeconds = 60) {
                     return stateValBuffer.ImmutableData(withLatch, timeoutSeconds);
                 })
            .def("RLatch", [](StateValueBuffer &stateValBuffer,
                             uint64_t timeoutSeconds = 60) { return stateValBuffer.RLatch(timeoutSeconds); })
            .def("UnRLatch", [](StateValueBuffer &stateValBuffer) { return stateValBuffer.UnRLatch(); })
            .def("MutableData", [](StateValueBuffer &stateValBuffer) {
                auto ptr = stateValBuffer.MutableData();
                auto size = stateValBuffer.GetSize();
                return py::memoryview::from_memory(ptr, size, false);
            })
            .def("GetSize", [](StateValueBuffer &stateValBuffer) { return stateValBuffer.GetSize(); });
    }));

PybindDefineRegisterer g_pybind_define_f_ReadOnlyMemoryViewBuffer(
    "ReadOnlyMemoryViewBuffer", PRIORITY_LOW, ([](const py::module *m) {
        (void)py::class_<ShmMappingGuard>(*m, "_ShmMappingGuard")
            .def_property_readonly("base", [](const ShmMappingGuard &guard) {
                return reinterpret_cast<uintptr_t>(guard.mapping->Pointer());
            })
            .def_property_readonly("size", [](const ShmMappingGuard &guard) { return guard.mapping->GetMmapSize(); });
        (void)py::class_<NativeRegion>(*m, "_NativeRegion")
            .def_readonly("base", &NativeRegion::base)
            .def_readonly("size", &NativeRegion::length);
        (void)py::class_<NativeSelection, std::shared_ptr<NativeSelection>>(*m, "NativeRows")
            .def_readonly("pages", &NativeSelection::pages)
            .def_readonly("page_rows", &NativeSelection::pageRows)
            .def("split", &native_rows::Split, py::call_guard<py::gil_scoped_release>())
            .def_property_readonly("count", [](const NativeSelection &sel) { return sel.items.size(); });
        (void)py::class_<NativePlan, std::shared_ptr<NativePlan>>(*m, "NativeRowPlan", py::buffer_protocol())
            .def_buffer([](NativePlan &plan) {
                return py::buffer_info(reinterpret_cast<uint8_t *>(plan.spans.data()),
                                       plan.spans.size() * sizeof(native_rows::Row), true);
            })
            .def_readonly("size", &NativePlan::size)
            .def_readonly("extra_bytes", &NativePlan::extraBytes)
            .def_readonly("saved_intervals", &NativePlan::savedIntervals)
            .def_property_readonly("phase_ns", [](const NativePlan &plan) {
                const auto &t = plan.times;
                py::dict result;
                if (t.enabled) {
                    result["read_index_copy_ns"] = t.copy;
                    result["read_index_select_ns"] = t.select;
                    result["read_index_snapshot_ns"] = t.snapshot;
                    result["read_index_lock_wait_ns"] = t.lockWait;
                    result["read_index_dedup_ns"] = t.dedup;
                    result["read_index_build_ns"] = t.build;
                    result["read_index_sort_ns"] = t.sort;
                    result["read_index_merge_ns"] = t.merge;
                }
                return result;
            })
            .def_readonly("copied", &NativePlan::copied)
            .def_property_readonly("intervals", [](const NativePlan &plan) { return plan.ranges.size(); })
            .def_property_readonly("spans", [](const NativePlan &plan) {
                return py::bytes(reinterpret_cast<const char *>(plan.spans.data()),
                                 plan.spans.size() * sizeof(native_rows::Row));
            });
        using namespace native_rows;
        (void)py::class_<Domain, std::shared_ptr<Domain>>(*m, "_RowDomain")
            .def("scope", [](std::shared_ptr<Domain> domain) { return std::make_shared<Scope>(domain); })
            .def("table", [](std::shared_ptr<Domain> domain, uint64_t rows) {
                return std::make_shared<Table>(domain, rows);
            });
        (void)py::class_<native_rows::SealWriters>(*m, "_SealWriters")
            .def(py::init<const std::vector<int> &, size_t>())
            .def("stats", &native_rows::SealWriters::Stats);
        (void)py::class_<Scope, std::shared_ptr<Scope>>(*m, "_RowScope")
            .def("close", &Scope::Close)
            .def("parent", [](std::shared_ptr<Scope> scope, std::string key, uint64_t size, uint64_t pageBytes) {
                return std::make_shared<Grant>(scope, std::move(key), size, pageBytes);
            });
        (void)py::class_<Grant, std::shared_ptr<Grant>>(*m, "_RowGrant")
            .def("retire", &Grant::Retire)
            .def("revoke", &Grant::Revoke);
        (void)py::class_<Table, std::shared_ptr<Table>>(*m, "_RowTable")
            .def("set", &Table::Set)
            .def("install_slices", &Table::InstallSlices)
            .def("append_local", &Table::AppendLocal)
            .def("erase", &Table::Erase)
            .def("clear", &Table::Clear)
            .def("storage_stats", &Table::StorageStats)
            .def_property_readonly("storage_bytes", &Table::StorageBytes);
        (void)py::class_<ReadLanes>(*m, "_IndexedReaders")
            .def(py::init<const std::vector<int> &>())
            .def("stats", &ReadLanes::Stats);
        (void)py::class_<RowTicket>(*m, "_IndexedTicket")
            .def("wait", &RowTicket::Wait, py::call_guard<py::gil_scoped_release>())
            .def("ready", &RowTicket::Ready)
            .def("retire_ready", &RowTicket::RetireReady)
            .def("retire", &RowTicket::Retire, py::call_guard<py::gil_scoped_release>())
            .def("drain", &RowTicket::Drain, py::call_guard<py::gil_scoped_release>());
        (void)py::class_<Indexed, std::shared_ptr<Indexed>>(*m, "_IndexedRows")
            .def_readonly("plan", &Indexed::plan)
            .def_readonly("tails", &Indexed::tails)
            .def_readonly("count", &Indexed::count)
            .def_readonly("scopes", &Indexed::scopes)
            .def_readonly("pages", &Indexed::pages)
            .def_property_readonly("keys", [](const Indexed &index) { return index.plan->KeyCount(); })
            .def("release", &Indexed::Release);
        (void)py::class_<NativeReadPage, std::shared_ptr<NativeReadPage>>(*m, "NativeReadPage", py::buffer_protocol())
            .def("_ShmRegion", &NativeReadPage::Region)
            .def("GetSize", [](const NativeReadPage &page) { return page.size; })
            .def("ImmutableData", [](std::shared_ptr<NativeReadPage> page, bool latch, uint64_t) {
                if (latch) {
                    throw py::value_error("Native READ pages already own a completed slot");
                }
                return page;
            })
            .def_buffer([](NativeReadPage &page) { return py::buffer_info(page.data, page.size, true); });
        (void)py::class_<ReadOnlyMemoryViewBuffer, std::shared_ptr<ReadOnlyMemoryViewBuffer>>(
            *m, "ReadOnlyMemoryViewBuffer", pybind11::buffer_protocol())
            .def("_ShmRegion", &ReadOnlyMemoryViewBuffer::ShmRegion)
            .def_buffer([](ReadOnlyMemoryViewBuffer &memViewBuffer) {
                return py::buffer_info(memViewBuffer.ImmutableData(), memViewBuffer.GetSize(), true);
            })
            .def("GetSize", [](ReadOnlyMemoryViewBuffer &memViewBuffer) { return memViewBuffer.GetSize(); });
    }));

PybindDefineRegisterer g_pybind_define_f_KVClient("KVClient", PRIORITY_LOW, [](const py::module *m) {
    py::enum_<ExistenceOpt>(*m, "ExistenceOpt")
        .value("NONE", ExistenceOpt::NONE)
        .value("NX", ExistenceOpt::NX)
        .export_values();

    py::enum_<DataPlacementPolicy>(*m, "DataPlacementPolicy")
        .value("PREFERRED_SAME_NODE", DataPlacementPolicy::PREFERRED_SAME_NODE)
        .value("REQUIRED_SAME_NODE", DataPlacementPolicy::REQUIRED_SAME_NODE)
        .value("PREFERRED_META_OWNER", DataPlacementPolicy::PREFERRED_META_OWNER)
        .export_values();

    py::enum_<ClientTransportProtocol>(*m, "ClientTransportProtocol")
        .value("TCP", ClientTransportProtocol::TCP)
        .value("URMA", ClientTransportProtocol::URMA)
        .export_values();

    py::class_<ObjectClientImpl, std::shared_ptr<ObjectClientImpl>>(*m, "KVClient")
        .def(py::init([](const std::string &host, int32_t port, int32_t connectTimeoutMs, const std::string &token,
                         const std::string &clientPublicKey, const std::string &clientPrivateKey,
                         const std::string &serverPublicKey, const std::string &accessKey, const std::string &secretKey,
                         const std::string &tenantId, int32_t reqTimeoutMs,
                         uint64_t fastTransportMemSize, const bool enableLocalCache,
                         const DataPlacementPolicy dataPlacementPolicy,
                         const std::vector<ClientTransportProtocol> &transportProtocols) {
            auto connectOpts = BuildKvConnectOptions(host, port, connectTimeoutMs, token, clientPublicKey,
                                                     clientPrivateKey, serverPublicKey, accessKey, secretKey, tenantId,
                                                     enableLocalCache, dataPlacementPolicy, reqTimeoutMs,
                                                     fastTransportMemSize, nullptr, transportProtocols);
            return std::make_unique<ObjectClientImpl>(connectOpts);
        }),
        py::arg("host"), py::arg("port"), py::arg("connectTimeoutMs"), py::arg("token"),
        py::arg("clientPublicKey"), py::arg("clientPrivateKey"), py::arg("serverPublicKey"), py::arg("accessKey"),
        py::arg("secretKey"), py::arg("tenantId"), py::arg("reqTimeoutMs"), py::arg("fastTransportMemSize"),
        py::arg("enableLocalCache") = true,
        py::arg("dataPlacementPolicy") = DataPlacementPolicy::PREFERRED_SAME_NODE,
        py::arg("transportProtocols") = std::vector<ClientTransportProtocol>{})
        .def(py::init([](const std::string &host, int32_t port, int32_t connectTimeoutMs, const std::string &token,
                         const std::string &clientPublicKey, const std::string &clientPrivateKey,
                         const std::string &serverPublicKey, const std::string &accessKey, const std::string &secretKey,
                         const std::string &tenantId, int32_t reqTimeoutMs,
                         uint64_t fastTransportMemSize, std::shared_ptr<IServiceDiscovery> serviceDiscovery,
                         const bool enableLocalCache, const DataPlacementPolicy dataPlacementPolicy,
                         const std::vector<ClientTransportProtocol> &transportProtocols) {
            auto connectOpts = BuildKvConnectOptions(host, port, connectTimeoutMs, token, clientPublicKey,
                                                     clientPrivateKey, serverPublicKey, accessKey, secretKey, tenantId,
                                                     enableLocalCache, dataPlacementPolicy, reqTimeoutMs,
                                                     fastTransportMemSize, serviceDiscovery, transportProtocols);
            return std::make_unique<ObjectClientImpl>(connectOpts);
        }),
        py::arg("host"), py::arg("port"), py::arg("connectTimeoutMs"), py::arg("token"),
        py::arg("clientPublicKey"), py::arg("clientPrivateKey"), py::arg("serverPublicKey"), py::arg("accessKey"),
        py::arg("secretKey"), py::arg("tenantId"), py::arg("reqTimeoutMs"), py::arg("fastTransportMemSize"),
        py::arg("serviceDiscovery"), py::arg("enableLocalCache") = true,
        py::arg("dataPlacementPolicy") = DataPlacementPolicy::PREFERRED_SAME_NODE,
        py::arg("transportProtocols") = std::vector<ClientTransportProtocol>{})
        .def("Init",
             [](ObjectClientImpl &client) {
                TraceGuard traceGuard = Trace::Instance().SetTraceUUID();
                bool needRollbackState;
                auto rc = client.Init(needRollbackState, true);
                client.CompleteHandler(rc.IsError(), needRollbackState);
                return rc;
             })
        .def("Set",
             [](ObjectClientImpl &client, const std::string &key, const py::buffer &val, WriteMode writeMode,
                uint32_t ttlSecond) {
                TraceGuard traceGuard = Trace::Instance().SetRequestTraceUUID();
                py::buffer_info info(val.request());
                StringView strView(reinterpret_cast<const char *>(info.ptr), info.size);
                SetParam param{ .writeMode = writeMode, .ttlSecond = ttlSecond };
                auto access = AccessRecorder::Object(AccessRecorderKey::DS_KV_CLIENT_SET);
                Status rc = client.Set(key, strView, param);
                access.ObjectKeyRef(key)
                    .WriteModeProvider([writeMode] { return static_cast<int>(writeMode); })
                    .TtlSecondProvider([ttlSecond] { return ttlSecond; })
                    .Result(rc)
                    .DataSize(info.size)
                    .Record();
                return rc;
             })
        .def("SetImmutable",
             [](ObjectClientImpl &client, const std::string &key, const py::buffer &value, WriteMode mode,
                const std::string &host, int port, const std::unordered_set<std::string> &dependencies) {
                 py::buffer_info info(value.request());
                 if (info.ndim != 1 || info.itemsize != 1 || info.strides.front() != 1) {
                     throw py::value_error("SetImmutable requires contiguous bytes");
                 }
                 py::gil_scoped_release release;
                 return SetImmutableEntry(client, key, info, mode, HostPort(host, port), dependencies);
             })
        .def("SetImmutableBatch", &SetImmutableBatch)
        .def("SetImmutableBatchAndBind", &SetImmutableBatchAndBind)
        .def("SetImmutableBatchConfirmed", &SetImmutableBatchConfirmed)
        .def("SetImmutableBatchConfirmedGroups", &SetImmutableBatchConfirmedGroups)
        .def("SetImmutableBatchConfirmedParallel", &SetImmutableBatchConfirmedParallel)
        .def("SetImmutableSealPairs", &SetImmutableSealPairs)
        .def("ChangeReferences",
             [](ObjectClientImpl &client, const std::vector<std::string> &keys, bool increase) {
                 py::gil_scoped_release release;
                 TraceGuard traceGuard = Trace::Instance().SetRequestTraceUUID();
                 std::vector<std::string> failed;
                 auto rc = increase ? client.GIncreaseRef(keys, failed) : client.GDecreaseRef(keys, failed);
                 return std::make_pair(rc, std::move(failed));
             })
        .def("QueryObjectSizes",
             [](ObjectClientImpl &client, const std::vector<std::string> &keys) {
                 py::gil_scoped_release release;
                 std::vector<uint64_t> sizes;
                 auto rc = client.QuerySize(keys, sizes, true);
                 return std::make_pair(rc, std::move(sizes));
             })
        .def("GetObjectLocations",
             [](ObjectClientImpl &client, const std::string &tenant, const std::vector<std::string> &keys) {
                 py::gil_scoped_release release;
                 std::vector<ObjMetaInfo> meta;
                 auto rc = client.GetObjMetaInfo(tenant, keys, meta);
                 std::vector<std::pair<uint64_t, std::vector<std::string>>> result;
                 for (auto &item : meta) {
                     result.emplace_back(item.objSize, std::move(item.locations));
                 }
                 return std::make_pair(rc, std::move(result));
             })
        .def("Append",
             [](ObjectClientImpl &client, const std::string &key, const py::buffer &val, WriteMode writeMode,
                uint32_t ttlSecond, bool isUpdateTtl, uint32_t initialCapacityBytes, uint64_t maxTotalSizeBytes) {
                TraceGuard traceGuard = Trace::Instance().SetRequestTraceUUID();
                py::buffer_info info(val.request());
                StringView strView(reinterpret_cast<const char *>(info.ptr), info.size);
                AppendParam param{ .writeMode = writeMode,
                                   .ttlSecond = ttlSecond,
                                   .isUpdateTtl = isUpdateTtl,
                                   .initialCapacityBytes = initialCapacityBytes,
                                   .maxTotalSizeBytes = maxTotalSizeBytes };
                auto access = AccessRecorder::Object(AccessRecorderKey::DS_KV_CLIENT_APPEND);
                Status rc = client.Append(key, strView, param);
                access.ObjectKeyRef(key)
                    .WriteModeProvider([writeMode] { return static_cast<int>(writeMode); })
                    .TtlSecondProvider([ttlSecond] { return ttlSecond; })
                    .AppendOptions(isUpdateTtl, initialCapacityBytes, maxTotalSizeBytes)
                    .Result(rc)
                    .DataSize(info.size)
                    .Record();
                return rc;
             })
        .def("SetValue",
             [](ObjectClientImpl &client, const py::buffer &val, WriteMode writeMode, uint32_t ttlSecond) {
                TraceGuard traceGuard = Trace::Instance().SetRequestTraceUUID();
                py::buffer_info info(val.request());
                StringView strView(reinterpret_cast<const char *>(info.ptr), info.size);
                SetParam param{ .writeMode = writeMode, .ttlSecond = ttlSecond };
                auto access = AccessRecorder::Object(AccessRecorderKey::DS_KV_CLIENT_SET);
                std::string key;
                auto rc = client.Set(strView, param, key);
                access.ObjectKeyRef(key)
                    .WriteModeProvider([writeMode] { return static_cast<int>(writeMode); })
                    .TtlSecondProvider([ttlSecond] { return ttlSecond; })
                    .Result(rc)
                    .DataSize(info.size)
                    .Record();
                return key;
             })
        .def("MSet",
             [](ObjectClientImpl &client, const std::vector<std::string> &keys, const std::vector<py::buffer> &vals,
                WriteMode writeMode, uint32_t ttlSecond, ExistenceOpt existenceOpt) {
                TraceGuard traceGuard = Trace::Instance().SetRequestTraceUUID();
                std::vector<StringView> values;
                MSetParam param{ .writeMode = writeMode, .ttlSecond = ttlSecond, .existence = existenceOpt };
                uint64_t totalSize = 0;
                for (const auto &val : vals) {
                    py::buffer_info info(val.request());
                    totalSize += info.size;
                    StringView strView(reinterpret_cast<const char *>(info.ptr), info.size);
                    values.emplace_back(strView);
                }
                std::vector<std::string> outFailedKeys;
                auto access = AccessRecorder::Object(AccessRecorderKey::DS_KV_CLIENT_MSETNX);
                auto rc = client.MSet(keys, values, param, outFailedKeys);
                access.ObjectKeysRef(keys)
                    .WriteModeProvider([writeMode] { return static_cast<int>(writeMode); })
                    .TtlSecondProvider([ttlSecond] { return ttlSecond; })
                    .Result(rc)
                    .DataSize(totalSize)
                    .Record();
                return std::make_pair(rc, std::move(outFailedKeys));
             })
        .def("MSetTx",
             [](ObjectClientImpl &client, const std::vector<std::string> &keys, const std::vector<py::buffer> &vals,
                WriteMode writeMode, uint32_t ttlSecond, ExistenceOpt existenceOpt) {
                (void)client;
                (void)keys;
                (void)vals;
                (void)writeMode;
                (void)ttlSecond;
                (void)existenceOpt;
                TraceGuard traceGuard = Trace::Instance().SetRequestTraceUUID();
                return Status(K_RUNTIME_ERROR, K_MSETTX_DEPRECATED_MSG);
             })
        .def("MCreate",
             [](ObjectClientImpl &client, const std::vector<std::string> &keys,
                const std::vector<uint64_t> &sizes, WriteMode writeMode, uint32_t ttlSecond) {
                TraceGuard traceGuard = Trace::Instance().SetRequestTraceUUID();
                FullParam param;
                param.writeMode = writeMode;
                param.ttlSecond = ttlSecond;

                std::vector<std::shared_ptr<Buffer>> buffers;
                uint64_t totalSize = 0;
                for (uint64_t size : sizes) {
                    totalSize += size;
                }
                auto status = client.MCreate(keys, sizes, param, buffers);
                if (status.IsError()) {
                    LOG(ERROR) << "MCreate failed:" << status.ToString();
                }

                py::list pyBuffers;
                if (status.IsOk()) {
                    for (auto &buf : buffers) {
                        pyBuffers.append(std::make_shared<StateValueBuffer>(std::move(buf)));
                    }
                }
                auto access = AccessRecorder::Object(AccessRecorderKey::DS_KV_CLIENT_MCREATE);
                access.ObjectKeysRef(keys)
                    .WriteModeProvider([writeMode] { return static_cast<int>(writeMode); })
                    .TtlSecondProvider([ttlSecond] { return ttlSecond; })
                    .Result(status)
                    .DataSize(totalSize)
                    .Record();
                return std::make_pair(status, std::move(pyBuffers));
             })
        .def("MSetBuffer",
             [](ObjectClientImpl &client, const std::vector<std::shared_ptr<StateValueBuffer>> &sv_buffers) {
                TraceGuard traceGuard = Trace::Instance().SetRequestTraceUUID();
                std::vector<std::shared_ptr<Buffer>> buffers;
                for (const auto &svb : sv_buffers) {
                    if (svb) {
                        buffers.push_back(svb->GetBuffer());
                    }
                }
                auto status = client.MSet(buffers);
                return status;
             })
        .def("MGetBuffer",
             [](ObjectClientImpl &client, const std::vector<std::string> &keys) {
                TraceGuard traceGuard = Trace::Instance().SetRequestTraceUUID();
                std::vector<Optional<Buffer>> buffers;
                py::list vals;
                uint64_t totalSize = 0;
                Status lastRc;
                auto access = AccessRecorder::Object(AccessRecorderKey::DS_KV_CLIENT_GET);
                Raii raii([&access, &totalSize, &lastRc, &keys] {
                    Status accessRc = (lastRc.GetCode() == K_NOT_FOUND) ? Status::OK() : lastRc;
                    access.ObjectKeysRef(keys).TimeoutMs(0).Result(accessRc).DataSize(totalSize).Record();
                });

                lastRc = client.Get(keys, 0, buffers);
                if (lastRc.IsError()) {
                    return std::make_pair(lastRc, std::move(vals));
                }

                for (auto &optBuf : buffers) {
                    if (!optBuf) {
                        vals.append(py::none());
                        continue;
                    }

                    auto svb = std::make_shared<StateValueBuffer>(
                        std::make_shared<Buffer>(std::move(optBuf.value()))
                    );
                    auto view = svb->ImmutableData(true);
                    if (view) {
                        totalSize += svb->GetSize();
                        vals.append(view);
                    } else {
                        vals.append(py::none());
                    }
                }
                return std::make_pair(lastRc, std::move(vals));
             })
        .def("ReadIntervals", &ReadIntervals<false>, py::call_guard<py::gil_scoped_release>())
        .def("ReadNativeIntervals", &NativeIntervals, py::call_guard<py::gil_scoped_release>())
        .def("SelectNativeRows", &SelectNativeRows)
        .def("PlanNativeRows", &PlanNativeRows, py::call_guard<py::gil_scoped_release>())
        .def("NewRowDomain", [](ObjectClientImpl &) {
            return std::make_shared<native_rows::Domain>(false, &ObjectClientImpl::RunRowJobs);
        })
        .def("NewClientRowDomain", [](ObjectClientImpl &) {
            return std::make_shared<native_rows::Domain>(native_rows::PhysicalIndexEnabled(), &ObjectClientImpl::RunRowJobs);
        })
        .def("PlanIndexedRows", &PlanIndexedRows<false>)
        .def("PlanIndexedRowsExact", &PlanIndexedRows<true>)
        .def("PlanIndexedPairs", &PlanIndexedRows<false, true>)
        .def("PlanIndexedPairsExact", &PlanIndexedRows<true, true>)
        .def("NewIndexedReaders", [](ObjectClientImpl &client, const std::vector<int> &cpus) {
            py::gil_scoped_release release;
            if (!client.PrepareReadIssuers()) {
                throw std::runtime_error("Invalid READ issuer CPUs, parent affinity or pipeline configuration");
            }
            return std::make_unique<native_rows::ReadLanes>(cpus);
        })
        .def("SubmitIndexedPairs", &SubmitIndexedPairs)
        .def("AcquireIndexedPairs", &AcquireIndexedPairs)
        .def("ReadIndexedRows", &ReadIndexedRows, py::call_guard<py::gil_scoped_release>())
        .def("ReadNativeRows", &ReadNativeRows, py::call_guard<py::gil_scoped_release>())
        .def("ReadNativeGroups", &NativeGroups)
        .def("PrepareNativeReads", &ObjectClientImpl::PrepareNativeReads, py::call_guard<py::gil_scoped_release>())
        .def("ReleaseNativeGrants", &ObjectClientImpl::ReleaseNativeGrants, py::arg("group"),
             py::arg("keys") = std::vector<std::string>{}, py::call_guard<py::gil_scoped_release>())
        .def("ReleaseNativeKeys", &ObjectClientImpl::ReleaseNativeKeys, py::call_guard<py::gil_scoped_release>())
        .def("ReleaseNativeReads", &ObjectClientImpl::ReleaseNativeReads, py::call_guard<py::gil_scoped_release>())
        .def("NativeReadRecoveryTicket", [](ObjectClientImpl &client, const std::string &anchor) {
            std::string ticket;
            {
                py::gil_scoped_release release;
                ticket = client.NativeReadRecoveryTicket(anchor);
            }
            return py::bytes(ticket);
        })
        .def("RecoverNativeReads", &ObjectClientImpl::RecoverNativeReads, py::call_guard<py::gil_scoped_release>())
        .def("NativeReadStats", &ObjectClientImpl::NativeReadStatsSnapshot, py::call_guard<py::gil_scoped_release>())
        .def("ReadPackedIntervals", &ReadIntervals<true>, py::call_guard<py::gil_scoped_release>())
        .def("GetReadOnlyBuffers",
             [](ObjectClientImpl &client, const std::vector<std::string> &keys) {
                TraceGuard traceGuard = Trace::Instance().SetRequestTraceUUID();
                std::vector<Optional<Buffer>> buffers;
                py::list pyList;
                uint64_t totalSize = 0;
                Status lastRc;
                auto access = AccessRecorder::Object(AccessRecorderKey::DS_KV_CLIENT_GET);
                Raii raii([&access, &totalSize, &lastRc, &keys] {
                    Status accessRc = (lastRc.GetCode() == K_NOT_FOUND) ? Status::OK() : lastRc;
                    access.ObjectKeysRef(keys).TimeoutMs(0).Result(accessRc).DataSize(totalSize).Record();
                });
                Status rc;
                {
                    py::gil_scoped_release release;
                    rc = client.Get(keys, 0, buffers);
                }
                lastRc = rc;
                if (rc.IsError()) {
                    return std::make_pair(rc, std::move(pyList));
                }

                for (auto &buffer : buffers) {
                    if (!buffer) {
                        pyList.append(py::none());
                        continue;
                    }
                    std::shared_ptr<StateValueBuffer> stateValueBuffer =
                        std::make_shared<StateValueBuffer>(std::make_shared<Buffer>(std::move(buffer.value())));

                    pyList.append(py::cast(stateValueBuffer));
                    totalSize += stateValueBuffer->GetSize();
                }
                return std::make_pair(rc, std::move(pyList));
             })
        .def("Get",
             [](ObjectClientImpl &client, const std::vector<std::string> &keys) {
                TraceGuard traceGuard = Trace::Instance().SetRequestTraceUUID();
                std::vector<Optional<Buffer>> buffers;
                py::list vals;
                uint64_t totalSize = 0;
                Status lastRc;
                auto access = AccessRecorder::Object(AccessRecorderKey::DS_KV_CLIENT_GET);
                Raii raii([&access, &totalSize, &lastRc, &keys] {
                    Status accessRc = (lastRc.GetCode() == K_NOT_FOUND) ? Status::OK() : lastRc;
                    access.ObjectKeysRef(keys).TimeoutMs(0).Result(accessRc).DataSize(totalSize).Record();
                });
                Status rc;
                {
                    py::gil_scoped_release release;
                    rc = client.Get(keys, 0, buffers);
                }
                lastRc = rc;
                if (rc.IsError()) {
                    return std::make_pair(rc, std::move(vals));
                }
                for (auto &buffer : buffers) {
                    if (!buffer) {
                        vals.append(py::none());
                        continue;
                    }
                    // Use the SDK-internal helper so the copy still works when the buffer was
                    // returned from a shm layout without a metadata header (DisabledLock → no
                    // latch needed); other latch errors still surface as None.
                    std::string tmpData;
                    Buffer *buf = &(*buffer);
                    Status status = buf->CopyDataWithRLatch([&tmpData, buf] {
                        tmpData.assign(reinterpret_cast<const char *>(buf->ImmutableData()), buf->GetSize());
                        return Status::OK();
                    });
                    if (status.IsOk()) {
                        totalSize += tmpData.size();
                        vals.append(py::bytes(tmpData));
                    } else {
                        LOG(ERROR) << "CopyDataWithRLatch failed:" << status.ToString();
                        vals.append(py::none());
                    }
                }
                return std::make_pair(rc, std::move(vals));
             })
        .def("Del",
             [](ObjectClientImpl &client, const std::vector<std::string> &keys) {
                py::gil_scoped_release release;
                TraceGuard traceGuard = Trace::Instance().SetRequestTraceUUID();
                std::vector<std::string> failedKeys;
                auto access = AccessRecorder::Object(AccessRecorderKey::DS_KV_CLIENT_DELETE);
                auto status = client.Delete(keys, failedKeys);
                access.ObjectKeysRef(keys).Result(status).Record();
                return std::make_pair(status, std::move(failedKeys));
             })
        .def("generate_key",
             [](ObjectClientImpl &client, const std::string &prefix) {
                TraceGuard traceGuard = Trace::Instance().SetRequestTraceUUID();
                std::string key;
                Status rc = client.GenerateKey(key, prefix);
                return std::make_pair(rc, std::move(key));
             })
        .def("exist",
             [](ObjectClientImpl &client, const std::vector<std::string> &keys) {
                py::gil_scoped_release release;
                TraceGuard traceGuard = Trace::Instance().SetRequestTraceUUID();
                std::vector<bool> exists;
                auto access = AccessRecorder::Object(AccessRecorderKey::DS_KV_CLIENT_EXIST);
                Status rc = client.Exist(keys, exists, true, false);
                access.ObjectKeysRef(keys).Result(rc).Record();
                return std::make_pair(rc, std::move(exists));
             })
        .def("expire",
             [](ObjectClientImpl &client, const std::vector<std::string> &keys, uint32_t ttlSecond) {
                TraceGuard traceGuard = Trace::Instance().SetRequestTraceUUID();
                std::vector<std::string> failedKeys;
                Status rc = client.Expire(keys, ttlSecond, failedKeys);
                return std::make_pair(rc, std::move(failedKeys));
             })
        .def("HealthCheck",
             [](ObjectClientImpl &client) {
                TraceGuard traceGuard = Trace::Instance().SetTraceUUID();
                ServerState state;
                Status healthState = client.HealthCheck(state);
                return healthState;
            });
});

PybindDefineRegisterer g_pybind_define_f_SetParam("SetParam", PRIORITY_LOW, [](const py::module *m) {
    py::class_<SetParam>(*m, "SetParam")
        .def(py::init<>())
        .def_readwrite("write_mode", &SetParam::writeMode)
        .def_readwrite("ttl_second", &SetParam::ttlSecond)
        .def_readwrite("existence", &SetParam::existence);
});
}  // namespace datasystem
