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

#ifndef DATASYSTEM_COMMON_RDMA_URMA_READ_EXPORT_H
#define DATASYSTEM_COMMON_RDMA_URMA_READ_EXPORT_H

#include <sys/random.h>
#include <ub/umdk/urma/urma_opcode.h>
#include "datasystem/common/rdma/packed_read_export.h"
#include "datasystem/common/rdma/urma_dlopen_util.h"

namespace datasystem {
class UrmaReadExport final : public ReadExportEndpoint {
public:
    ~UrmaReadExport() override
    {
        if (jetty_ && ds_urma_delete_jetty(jetty_) != URMA_SUCCESS) {
            return;
        }
        if (jfr_ && ds_urma_delete_jfr(jfr_) != URMA_SUCCESS) {
            return;
        }
        if (cq_ && ds_urma_delete_jfc(cq_) != URMA_SUCCESS) {
            return;
        }
        if (ctx_) {
            (void)ds_urma_delete_context(ctx_);
        }
    }

    bool Open(urma_device_t *device, const urma_context_t *worker, uint8_t priority, uint32_t workerToken)
    {
        if (ctx_ || !worker || !device) {
            return false;
        }
        workerToken_ = workerToken;
        if (!Token(jettyToken_)) {
            return false;
        }
        ctx_ = ds_urma_create_context(device, worker->eid_index);
        if (ctx_ == worker) {
            ctx_ = nullptr;
            return false;
        }
        if (!ctx_ || std::memcmp(ctx_->eid.raw, worker->eid.raw, URMA_EID_SIZE)) {
            return false;
        }
        urma_jfc_cfg_t cq{};
        cq.depth = 256;
        cq_ = ds_urma_create_jfc(ctx_, &cq);
        if (!cq_) {
            return false;
        }
        urma_jfr_cfg_t jfr{};
        jfr.depth = 256;
        jfr.flag.bs.token_policy = URMA_TOKEN_PLAIN_TEXT;
        jfr.flag.bs.tag_matching = URMA_NO_TAG_MATCHING;
        jfr.trans_mode = URMA_TM_RM;
        jfr.min_rnr_timer = URMA_TYPICAL_MIN_RNR_TIMER;
        jfr.jfc = cq_;
        jfr.token_value.token = jettyToken_;
        jfr.max_sge = 1;
        jfr_ = ds_urma_create_jfr(ctx_, &jfr);
        if (!jfr_ || jfr_->jfr_cfg.flag.bs.token_policy != URMA_TOKEN_PLAIN_TEXT) {
            return false;
        }
        urma_jetty_cfg_t config{};
        config.flag.bs.share_jfr = URMA_SHARE_JFR;
        config.shared.jfr = jfr_;
        config.shared.jfc = cq_;
        config.jfs_cfg.depth = 32;
        config.jfs_cfg.trans_mode = URMA_TM_RM;
        config.jfs_cfg.priority = priority;
        config.jfs_cfg.max_sge = 1;
        config.jfs_cfg.rnr_retry = URMA_TYPICAL_RNR_RETRY;
        config.jfs_cfg.jfc = cq_;
        config.jfs_cfg.flag.bs.multi_path = 1;
        jetty_ = ds_urma_create_jetty(ctx_, &config);
        return jetty_ && jetty_->urma_ctx == ctx_ && jetty_->jetty_id.id && jetty_->jetty_id.uasid == ctx_->uasid
               && !std::memcmp(jetty_->jetty_id.eid.raw, ctx_->eid.raw, URMA_EID_SIZE);
    }

    bool Register(uint64_t address, uint64_t length, ReadExportWire &wire, void *&handle) override
    {
        uint32_t token = 0;
        if (!jetty_ || !Token(token)) {
            return false;
        }
        urma_seg_cfg_t config{};
        config.va = address;
        config.len = length;
        config.flag.bs.token_policy = URMA_TOKEN_PLAIN_TEXT;
        config.flag.bs.access = URMA_ACCESS_READ;
        config.token_value.token = token;
        auto *segment = ds_urma_register_seg(ctx_, &config);
        handle = segment;
        if (!segment) {
            return false;
        }
        urma_seg_attr_t readOnly{};
        readOnly.bs.token_policy = URMA_TOKEN_PLAIN_TEXT;
        readOnly.bs.access = URMA_ACCESS_READ;
        const auto &s = segment->seg;
        if (segment->urma_ctx != ctx_ || s.ubva.va != address || s.len != length || s.attr.value != readOnly.value
            || s.ubva.uasid != ctx_->uasid || std::memcmp(s.ubva.eid.raw, ctx_->eid.raw, URMA_EID_SIZE)) {
            return false;
        }
        wire.jettyId = jetty_->jetty_id.id;
        wire.jettyToken = jettyToken_;
        wire.Encode(s.ubva.eid.raw, s.ubva.uasid, s.token_id, s.ubva.va, s.len, s.attr.value, token);
        return true;
    }

    bool Unregister(void *handle) override
    {
        return handle && ds_urma_unregister_seg(static_cast<urma_target_seg_t *>(handle)) == URMA_SUCCESS;
    }

private:
    bool Token(uint32_t &out) const
    {
        uint32_t token = 0;
        do {
            if (getrandom(&token, sizeof(token), 0) != sizeof(token)) {
                return false;
            }
        } while (!token || token == workerToken_ || token == jettyToken_);
        out = token;
        return true;
    }

    urma_context_t *ctx_ = nullptr;
    urma_jfc_t *cq_ = nullptr;
    urma_jfr_t *jfr_ = nullptr;
    urma_jetty_t *jetty_ = nullptr;
    uint32_t workerToken_ = 0;
    uint32_t jettyToken_ = 0;
};
}  // namespace datasystem
#endif
