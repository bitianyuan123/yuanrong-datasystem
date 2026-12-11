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
 * Description: Result codes of the onload client library. Values are shared with the Python contract.
 */
#ifndef DATASYSTEM_CLIENT_HISPARSE_ONLOAD_INCLUDE_HISPARSE_ONLOAD_STATUS_H
#define DATASYSTEM_CLIENT_HISPARSE_ONLOAD_INCLUDE_HISPARSE_ONLOAD_STATUS_H

#include <cstdint>

namespace datasystem {
namespace hisparse_onload {
enum class StatusCode : int32_t {
    K_OK = 0,
    K_INVALID_ARGUMENT = 1,
    K_NOT_FOUND = 2,
    K_STALE = 3,
    K_NO_CAPACITY = 4,
    K_TIMEOUT = 5,
    K_PENDING = 6,
    K_NOT_SUPPORTED = 7,
    K_CORRUPT = 8,
    K_CONFLICT = 9,
    K_UNKNOWN_COMMIT = 10,
    K_CANCELLED = 11,
    K_INTERNAL = 12,
};

struct Status {
    StatusCode code{ StatusCode::K_OK };

    Status() = default;
    explicit Status(StatusCode c) : code(c)
    {
    }

    static Status OK()
    {
        return Status();
    }

    bool IsOk() const
    {
        return code == StatusCode::K_OK;
    }

    bool IsError() const
    {
        return !IsOk();
    }

    bool Is(StatusCode c) const
    {
        return code == c;
    }
};
}  // namespace hisparse_onload
}  // namespace datasystem

#endif  // DATASYSTEM_CLIENT_HISPARSE_ONLOAD_INCLUDE_HISPARSE_ONLOAD_STATUS_H
