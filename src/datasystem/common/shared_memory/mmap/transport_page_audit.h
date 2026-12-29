/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 * http://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#ifndef DATASYSTEM_TRANSPORT_PAGE_AUDIT_H
#define DATASYSTEM_TRANSPORT_PAGE_AUDIT_H

#include <cinttypes>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <sstream>
#include <string_view>

namespace datasystem::memory {
class TransportPageAudit {
public:
    static bool Enabled()
    {
        const char *setting = std::getenv("DS_URMA_PAGE_AUDIT");
        return setting && std::string_view(setting) == "1";
    }

    static std::string Describe(const char *role, const void *base, size_t size)
    {
        std::ifstream smaps("/proc/self/smaps");
        return Summarize(smaps, role, reinterpret_cast<uintptr_t>(base), size);
    }

    static std::string Summarize(std::istream &smaps, const char *role, uintptr_t base, size_t size)
    {
        std::ostringstream out;
        out << "[URMA_PAGE_AUDIT] role=" << role << " bytes=" << size;
        const auto end = base + size;
        uintptr_t next = base;
        bool inside = false;
        std::string line;
        TransportPageAudit stats;
        while (std::getline(smaps, line)) {
            uintptr_t lo, hi;
            if (std::sscanf(line.c_str(), "%" SCNxPTR "-%" SCNxPTR, &lo, &hi) == 2) {
                if (lo >= end) {
                    break;
                }
                inside = hi > base;
                if (inside) {
                    if (lo != next || hi > end || lo >= hi) {
                        return out.str() + " status=ambiguous";
                    }
                    next = hi;
                    ++stats.regions;
                }
            } else if (inside && !stats.Add(line)) {
                return out.str() + " status=mixed";
            }
        }
        if (!stats.regions || next != end || stats.regions != stats.flags || !stats.kernel || !stats.mmu) {
            return out.str() + " status=unavailable";
        }
        out << " status=ok regions=" << stats.regions << " kernel_kib=" << stats.kernel << " mmu_kib=" << stats.mmu
            << " rss_kib=" << stats.rss << " anon_huge_kib=" << stats.anon << " shmem_pmd_kib=" << stats.shmem
            << " file_pmd_kib=" << stats.file << " hugetlb_kib=" << stats.huge << " ht=" << stats.ht
            << " hg=" << stats.hg << " nh=" << stats.nh;
        return out.str();
    }

private:
    TransportPageAudit() = default;

    bool Add(const std::string &line)
    {
        std::istringstream fields(line);
        std::string name;
        fields >> name;
        if (name == "VmFlags:") {
            ++flags;
            while (fields >> name) {
                ht += name == "ht";
                hg += name == "hg";
                nh += name == "nh";
            }
            return true;
        }
        uint64_t value;
        if (!(fields >> value)) {
            return true;
        }
        if (name == "KernelPageSize:" || name == "MMUPageSize:") {
            auto &target = name == "KernelPageSize:" ? kernel : mmu;
            if (target && target != value) {
                return false;
            }
            target = value;
        } else if (name == "Rss:") {
            rss += value;
        } else if (name == "AnonHugePages:") {
            anon += value;
        } else if (name == "ShmemPmdMapped:") {
            shmem += value;
        } else if (name == "FilePmdMapped:") {
            file += value;
        } else if (name == "Private_Hugetlb:" || name == "Shared_Hugetlb:") {
            huge += value;
        }
        return true;
    }

    uint64_t regions = 0, flags = 0, kernel = 0, mmu = 0, rss = 0;
    uint64_t anon = 0, shmem = 0, file = 0, huge = 0, ht = 0, hg = 0, nh = 0;
};
}  // namespace datasystem::memory

#endif
