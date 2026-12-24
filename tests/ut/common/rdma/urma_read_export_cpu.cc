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

// Standalone CPU provider. Link only this file with the system URMA headers and -I src.
#ifdef NDEBUG
#error This standalone test requires assertions.
#endif
#include <cassert>
#include "datasystem/common/rdma/urma_read_export.h"

namespace {
urma_device_t device{};
urma_context_t worker{};
urma_context_t isolated{};
urma_jfc_t cq{};
urma_jfr_t jfr{};
urma_jetty_t jetty{};
urma_target_seg_t target{};
bool widen = false;
bool refuse = false;
bool alias = false;
int deletes = 0;
constexpr uint32_t WORKER_TOKEN = 0xACFE;
}  // namespace

urma_context_t *ds_urma_create_context(urma_device_t *dev, uint32_t index)
{
    assert(dev == &device && index == worker.eid_index);
    return alias ? &worker : &isolated;
}

urma_jfc_t *ds_urma_create_jfc(urma_context_t *ctx, const urma_jfc_cfg_t *cfg)
{
    assert(ctx == &isolated && cfg->depth);
    return &cq;
}

urma_jfr_t *ds_urma_create_jfr(urma_context_t *ctx, const urma_jfr_cfg_t *cfg)
{
    assert(ctx == &isolated && cfg->jfc == &cq && cfg->trans_mode == URMA_TM_RM);
    assert(cfg->flag.bs.token_policy == URMA_TOKEN_PLAIN_TEXT && cfg->token_value.token);
    assert(cfg->token_value.token != WORKER_TOKEN);
    jfr.jfr_cfg = *cfg;
    return &jfr;
}

urma_jetty_t *ds_urma_create_jetty(urma_context_t *ctx, urma_jetty_cfg_t *cfg)
{
    assert(ctx == &isolated && cfg->shared.jfr == &jfr && cfg->jfs_cfg.trans_mode == URMA_TM_RM);
    jetty.urma_ctx = ctx;
    jetty.jetty_id.eid = ctx->eid;
    jetty.jetty_id.uasid = ctx->uasid;
    jetty.jetty_id.id = 89;
    return &jetty;
}

urma_target_seg_t *ds_urma_register_seg(urma_context_t *ctx, const urma_seg_cfg_t *cfg)
{
    assert(ctx == &isolated && cfg->flag.bs.access == URMA_ACCESS_READ);
    assert(cfg->flag.bs.token_policy == URMA_TOKEN_PLAIN_TEXT && cfg->token_value.token);
    assert(cfg->token_value.token != WORKER_TOKEN && cfg->token_value.token != jfr.jfr_cfg.token_value.token);
    target.urma_ctx = ctx;
    target.seg.ubva.va = cfg->va;
    target.seg.ubva.eid = ctx->eid;
    target.seg.ubva.uasid = ctx->uasid;
    target.seg.len = cfg->len;
    target.seg.attr.bs.token_policy = cfg->flag.bs.token_policy;
    target.seg.attr.bs.access = widen ? URMA_ACCESS_WRITE : cfg->flag.bs.access;
    return &target;
}

urma_status_t ds_urma_unregister_seg(urma_target_seg_t *segment)
{
    assert(segment == &target);
    return refuse ? URMA_FAIL : URMA_SUCCESS;
}

urma_status_t ds_urma_delete_jetty(urma_jetty_t *handle)
{
    assert(handle == &jetty);
    return URMA_SUCCESS;
}

urma_status_t ds_urma_delete_jfr(urma_jfr_t *handle)
{
    assert(handle == &jfr);
    return URMA_SUCCESS;
}

urma_status_t ds_urma_delete_jfc(urma_jfc_t *handle)
{
    assert(handle == &cq);
    return URMA_SUCCESS;
}

urma_status_t ds_urma_delete_context(urma_context_t *ctx)
{
    assert(ctx == &isolated);
    ++deletes;
    return URMA_SUCCESS;
}

int main()
{
    using namespace datasystem;
    worker.eid.raw[0] = isolated.eid.raw[0] = 3;
    isolated.uasid = 42;
    alias = true;
    {
        UrmaReadExport endpoint;
        assert(!endpoint.Open(&device, &worker, 0, WORKER_TOKEN));
    }
    assert(deletes == 0);
    alias = false;
    {
        auto endpoint = std::make_shared<UrmaReadExport>();
        assert(endpoint->Open(&device, &worker, 0, WORKER_TOKEN));
        const auto page = ReadExportRegion::Cost(2, 1);
        void *p = mmap(nullptr, page, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
        assert(p != MAP_FAILED);
        auto owner = std::shared_ptr<void>(p, [page](void *address) { munmap(address, page); });
        auto budget = std::make_shared<ReadReservationBudget>();
        ReadReservation pending;
        assert(pending.Prepare(p, 2, 1, owner, budget->Reserve(page, page, 1), [&](uint32_t) { return endpoint; }));
        assert(target.seg.ubva.va == reinterpret_cast<uintptr_t>(p) && target.seg.len == page);
        auto region = pending.Take(p, 2, 1, owner, std::make_shared<int>(1));
        assert(region && region->Wire(0) && region->Wire(0)->segment[43] == 0x41);
        assert(region->Revoke());
        const uint8_t content[] = { 8, 9 };
        for (bool invalid : { false, true }) {
            widen = invalid;
            ReadExportSnapshot snapshot;
            assert(snapshot.Copy(content, sizeof(content), 1));
            assert(snapshot.Register(endpoint) == !invalid);
            assert((snapshot.Wire(0) == nullptr) == invalid);
            if (!invalid) {
                auto wire = snapshot.Wire(0);
                assert(wire->jettyId == 89 && wire->jettyToken == jfr.jfr_cfg.token_value.token);
                assert(wire->segment.size() == 48 && wire->segment[43] == 0x41);
            }
            refuse = true;
            assert(!snapshot.Revoke());
            assert(!snapshot.Wire(0));
            assert(*reinterpret_cast<const uint8_t *>(target.seg.ubva.va) == content[0]);
            refuse = false;
            assert(snapshot.Revoke());
        }
    }
    assert(deletes == 1);
}
