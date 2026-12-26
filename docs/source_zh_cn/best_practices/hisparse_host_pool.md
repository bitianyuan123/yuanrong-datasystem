# HiSparse 主机内存池的读写与回收

此版本以 `abbfde3b6` 和 UMDK 25.12.0-B089 为基线。Python 页对象、清单、收据和交接协议与配套开发分支相同，两个版本使用相同的对象键和序列化格式。reader 和 owner 均显式配置 host、port。旧 SDK 的 owner 使用 `enable_cross_node_connection=False` 固定连接；服务发现或可切换到备节点的写客户端均不能执行条件写。默认路径使用整页 `get_read_only_buffers` 保活对象并校验摘要。按需读取需要两侧 worker 和客户端同时升级。

HiSparse 对象沿用主线的 `hs1.<摘要>...` 键格式。历史 SDK 的对象键校验允许分段点号，保留 255 字节上限，同时拒绝路径分隔符、单独的 `.` 与 `..` 以及租户分隔符 `$`。NX 会逐项校验清单依赖。worker 仍依据认证身份构造租户命名空间，客户端无需翻译逻辑引用。

两侧 worker 及其内置 master 均使用此版本。元数据查询沿初次路由和重定向透传与新版本同号的 `QueryMetaReqPb.skip_add_location = 7`，仅查询大小或存在性时不会在目录中登记请求者为副本。老 master 会忽略此 protobuf 可选字段，混合部署不能据此验证本机窗口限额。严格目录查询另外设置 `QuerySizeReqPb.require_complete = 6`。元数据路由或远端 RPC 失败时先尝试已启用的 etcd 后备。主目录确认不存在或后备找到实际元数据后才确认这一项；单凭失败的 RPC、etcd 超时或后备查无记录都会留下未确认项并报错。普通大小查询和存在性查询保留旧版错误处理。阶段一使用普通 KV worker→worker URMA 和本地 GPU 搬运。单机 pipeline RH2D 的构建选项和 MLCacheDirect 不属于这组 API 的依赖。


推理进程使用两个已认证的 `KVClient`，分别连接计算节点的 reader worker 和池内选定的 owner worker。reader 使用本地缓存和注册会话，owner 使用显式 host、port。将模型权重、量化/布局、TP 分片、索引器版本及租户内的共享范围纳入 namespace。DataSystem 的租户凭据决定跨租户访问权限。

```python
from yr.datasystem import HiSparseStore, KVClient

reader = KVClient(local_host, local_port)
owner = KVClient(pool_host, pool_port, enable_cross_node_connection=False)
reader.init()
owner.init()
store = HiSparseStore(reader, 1 << 20, owner_client=owner, namespace=compatibility_id)
shard = store.put("prefill.164.layer0", b"abcdefgh")
store.publish_manifest(prefix_key, {"kv": shard}, op_id="publish.164", required_roles={"kv"})
with store.retain(prefix_key) as page:
    with store.acquire_read(page["kv"]) as lease:
        selected = bytes(lease.view[2:4])
```

`set_immutable` 向指定 worker 发一次 NX 发布，转发相同凭据、写模式和依赖键。该 worker 不可用时此次调用失败；调用方可以使用原 op_id 重试。集群随后仍可迁移数据。`store.locations(refs)` 逐项返回对象大小和数据副本的目录标识。B089 的 master 记录通告地址，worker 在返回 `GetObjMetaInfo` 时将其转换成集群分配的 worker ID；较新版直接返回通告端点。历史客户端依赖 worker ID 查询路由，此移植保留其公共接口。

双机验收时，在每台显式固定连接的 worker 上分别写入新的本地探针，读取目录并核对对象长度。要求每个探针只有一个非空标识，两个 worker 的标识相异。随后验证全新对象在首次跨节点读取前只登记了目标 owner 的标识。重建集群后重新识别两个节点。启用租户认证时查询位置需要有元数据读取权限的 AK/SK。传输介质通过 native transport 指标核验。

## 按需读取并独立校验 KV 片段

原有逻辑页和整对象提交规则保持不变。以每页 64 个 token 为例，框架先按 `divmod(token_id, 64)` 找到逻辑页和行号，再按布局将需要的行、平面、量化参数转换为对象内字节区间。准入时持有的角色映射给出完整的 `ObjectRef`，后续读取沿用该版本。稀疏读取只改变读出的字节范围和缓冲区寻址。

### 按数据来源选择完整性策略

`HISPARSE_INTEGRITY_MODE` 决定内容验证，`KVClient.read_intervals` 负责取回指定字节。两者都不改变租户权限、对象读保护、长度、目的地址和完成状态检查。

| 读取端 | `data` | `data2` | 可信内存 `data3` |
|---|---|---|---|
| `strict`（默认） | 整页校验 | 按分块表校验 | 整页校验 |
| `standard` | 整页校验 | 按分块表校验 | 按原始源偏移读取，局部读不重算内容摘要 |
| `sample` | 整页校验 | 按分块表校验 | 入选对象整页校验，其余与 `standard` 相同 |

`standard` 和 `sample` 仅用于受信、不可变、易失的主存对象，配置 `HISPARSE_SPARSE_CHUNK_BYTES=0`。每次写入保留整页摘要，在指定写入端的 NX 操作后读回确认内容，成功后才能发布收据。相同键已存在时也要确认。对象键为 `hs1.<域>.m.data3.<操作摘要>.<字节数>.<内容摘要>`，不建立分块表。该模式下，发布后的静默损坏可能无法在局部读取时发现。持久化、严格完整性和故障排查场景继续使用 `strict`。

`sample` 按操作摘要前 16 个十六进制字符转整数后对 10000 取余，小于 `HISPARSE_INTEGRITY_SAMPLE_BPS` 的对象入选。取值 1 至 10000，默认 100。同一操作跨次访问选择相同，10000 表示全部对象。抽样不能证明每次 HBM 写入都正确。

使用配套 HiSparse 上层时可选 `HISPARSE_READ_POLICY=exact`，它保留离散区间，不补读空隙。`data2` 仍需覆盖校验块，抽中的 `data3` 仍做整页校验。无对应能力或只允许整读的旧对象在该策略下拒绝读取，需用 `auto` 或整页模式。直接调用 SDK 时，应检查 `lease.ranges` 与本次计数。RH2D 需在实际取数的池端配置同一策略，并核对设备端可见字节及最终内容。

### 严格模式的写入格式与升级

- `HiSparseStore(..., sparse_chunk_bytes=N)` 优先于环境变量 `HISPARSE_SPARSE_CHUNK_BYTES`。默认值 0 沿用原写入格式。启用时 N 为 1 到 `2**63 - 1` 之间的整数字节数，支持按 576 B 等实际行步长分块。长度不超过 N 的对象继续使用原格式。长对象的实际分块大小从 N 开始按倍数 2 增大，直到块数不超过 4096。
- `sparse_index_max_bps` 优先于 `HISPARSE_CHUNK_INDEX_MAX_BPS`，默认 0 不限制表占比。传入 1 至 10000 的整数，以万分比限制**每个对象单份 Base64 摘要表**的大小。此预算不含字段名、键、其余元数据及多份记录中的重复写入。仅设置预算不会启用分块。私有请求沿用创建时父 store 的两个参数，恢复后按已保存的引用读取，重放写入时保持相同的分块与预算设置。
- 新对象的 `digest` 仍是整对象 SHA-256。写者还计算每个块的 SHA-256，尾块取实际长度。`ObjectRef.to_dict()` 额外携带实际 `chunk_bytes` 和按源顺序拼接的 `chunk_digests`，每块 32 B，序列化为 Base64。`data2` 键将对象长度、整页摘要、块大小和摘要表绑定到该版本。接收方用 `ObjectRef.from_dict()` 解析，SDK 按租户会话、作用域和不可变键校验引用。摘要表无需额外对象、逐块目录查询或独立回收。清单、收据和交接记录会增大，应同时评估发布耗时、元数据和读放大。
- 先更新所有相关 worker、原生客户端、Python 绑定和读写及离线清理程序。B089 原有 `read(ReadParam)` 不能证明批量 URMA 偏移正确。两版都要求新的 `ReadIntervals` 绑定，主线还要求本地 worker 路由。`supports_read_intervals()` 只探测客户端。上线前用至少两个对象的不同非零偏移验证跨节点读，再启用写入与稀疏读策略。
- 新 SDK 可混读上述格式，分块写开关为 0 也能读已有分块对象。旧 SDK 无法解释新增字段或新键。新实验使用独立 namespace 并固定同一操作的写配置，重试时更改格式会产生冲突。回退时先切回整页读取并保留新版 SDK，待在途读写和交接排空、完成旧命名空间回收后再降级。共享发布仍以实际胜出的清单为准。

### 在校验表和读取字节之间取舍

设载荷长为 S、实际块宽为 C、块数为 K。K 等于 `ceil(S/C)`，单份表长为 `4 × ceil(32 × K / 3)` 字节。SDK 按 4096 块上限及表长预算选择满足条件的最小 `C = N × 2^m`。若连两块的表都放不下，写入沿用原整对象格式。读取 `data2` 时始终按引用中的实际块宽选择和校验区间。

例如每页 64 行，每行 576 B，设置 `sparse_chunk_bytes=576` 时，读取孤立一行的最小载荷和写入校验表随预算一起变化。下表为字节数推算，实际网络传输与时延还受批次和缓存命中影响。

| 预算参数 | 实际块宽 | 块数 | 单份 Base64 表 | 孤立一行的最小读取量 |
| --- | --- | --- | --- | --- |
| 0（不限制） | 576 B | 64 | 2732 B | 576 B |
| 500（5%） | 1152 B | 32 | 1368 B | 1152 B |
| 100（1%） | 4608 B | 8 | 344 B | 4608 B |
| 10（0.1%） | 整对象 | 无表 | 0 B | 36864 B |

选型时固定请求轨迹，一并查看写入阶段的 `write_record_bytes`、耗时、读阶段的 `materialized_bytes` 和端到端 p99。按各阶段差分统计，避免将历史页首次发布的开销重复计入每个 decode 步骤。

### 读接口与紧凑地址

`store.sparse_read_granularity(ref)` 返回可用的字节粒度。原始区间为 1，分块校验为实际块宽，仅整读或 reader 无能力时为 0。`acquire_sparse_reads` 接受有序的 `(ref, [(源字节偏移, 字节数), ...])`，按输入对象顺序返回独立租约和本次统计。每项区间列表非空，长度为正，区间不能越界。SDK 排序、求并集，仅对分块校验按块向外对齐，再合并相邻范围。数据缺失、短读、校验错误或无权访问时调用失败，释放本调用的全部租约。分块模式下，未选中块在以后访问时校验。

以下用 8 B 小块展示寻址。生产分块应使用真实布局与负载测量。

```python
sparse = HiSparseStore(reader, 1 << 20, owner_client=owner, namespace=compatibility_id + ".sparse",
                       sparse_chunk_bytes=8, sparse_index_max_bps=0)
ref = sparse.put("example.1", bytes(range(64)))
leases, stats = sparse.acquire_sparse_reads([(ref, [(3, 2), (34, 2)])])
with leases[0] as lease:
    packed_start = 0
    for source_start, length in lease.ranges:
        if source_start <= 34 and 36 <= source_start + length:
            pos = packed_start + 34 - source_start
            assert bytes(lease.view[pos:pos + 2]) == bytes([34, 35])
            break
        packed_start += length
    else:
        raise RuntimeError("missing KV bytes")
```

区间读可用时 `lease.ranges == ((0, 8), (32, 8))`，源偏移 34 对应 `lease.view` 偏移 10。整页路径返回 `((0, 64),)`，源偏移 34 仍映射到 34。每个读取跨度须完全落在一个已返回区间内。单区间直接持有原生只读缓冲区，多区间按升序组成连续视图。原生批量缓冲直接导出只读视图，分离缓冲或超限拆批需要同时预留原生载荷和紧凑输出，返回前释放临时预算。窗口不足由调用者拆批或重试。并发读取同一不可变版本、同一对齐范围可共享底层读取，各自独立释放。持续持有租约直到 H2D 或 URMA 排空。缓存整页时显式请求全长，禁止将片段作为整页登记。

staged 在计算端映射 `lease.view`，RH2D 可由已授权的池端进程持有真实分块引用并重映射源 SGE。设备控制请求中的键、长度和整页摘要用于匹配已授权引用，不能单独重建摘要表。各模式始终核对返回范围和长度，内容校验受上述策略约束。GPU 路径和跨机传输字节需独立验证。

### Worker 和原生绑定

`KVClient.supports_read_intervals()` 只检测本机路由和绑定。reader 连接本机 worker，B089 禁用跨节点客户端路由，较新版本需 `enable_local_cache=True`。池端直通服务在 B 上也要使用本机 reader。调用 `read_intervals([(key, offset, size), ...])` 返回输入顺序的只读缓冲区，缺项、短读、非法范围均失败。返回列表的 `native_calls` 统计绑定调用，不含内部分片与重试。只对不可变对象跨轮组合读取。

区间请求查询目录时携带 `skip_add_location`，防止 master 与 owner 同机时内联整对象或提前登记 A。只有完整 SHM 可以异步登记副本。URMA 整对象聚合拼接包含元数据和对齐填充，含部分读取的批次改用逐对象传输。上线前在两端更新 worker 和 master，并验证跨机非零偏移、多段重复读取、整页补读、目录位置和设备计数。不完整 SHM 仍可能按对象容量预留，不能用 SDK 载荷推导 worker 内存占用。

### 观察和选择粒度

不同对象可合批，每次原生调用最多 10000 项，未开启 packed 时同键的多个不连续范围分轮。高密度读取、碎片过多、整页预热时可直接使用 `acquire_reads` 或显式全长区间。按源布局统计有效字节，再与下列计数及两端传输计数比较，分别量化块对齐、额外批次、拼接和真实链路开销。

| 本次返回字段 | 口径 |
| --- | --- |
| `exact_bytes`、`verified_bytes` | 新取得的原始区间字节与内容验证字节。全长读取计入验证字节。写入侧另记 `write_confirm_bytes` 与 `write_confirm_ns` |
| `sparse_selected_bytes` | 每项输入求区间并集后再累计，含整页，若上游已对齐则为对齐后的请求量 |
| `sparse_split_plans`、`sparse_split_bytes` | 因原生上限拆批的计划数量和拼接字节，该字节数已计入 `sparse_copy_bytes` |
| `sparse_pages`、`sparse_ranges` | 走区间读的项数及对齐合并后的区间数，含加入在途读取的项 |
| `sparse_fallback_pages` | 仅整读、抽样整读、缺后端能力、对齐覆盖整页的项数之和，分项为 `sparse_unindexed_pages`、`sparse_sampled_pages`、`sparse_backend_missing_pages`、`sparse_aligned_full_pages`。显式整页不算回退 |
| `native_calls`、`native_keys`、`materialized_bytes` | 本调用发起的原生批次、区间与整页项数、成功取得的载荷字节。加入在途读取不重复计。原生调用内部的 RPC 拆分、重试及额外物化要另查 |
| `native_ns`、`checksum_ns`、`sparse_copy_ns`、`sparse_copy_bytes` | 后端调用时间、校验及缓冲处理时间、其中单独剔出统计的多区间拼接时间与字节 |

## 前缀准入和多请求复用

`resolve(page_keys)` 按输入顺序返回角色到 `ObjectRef` 的映射，缺页为 `None`。同一批中的相同页键只查一次目录和清单。每个对象引用含 `key`、`size`、`digest`、`durable` 和 `op_id`。它没有固定数据地址、设备注册或长期读取权限。

需要先检查连续命中、再分配热槽时，用一次准入范围内的只读快照。每个使用者独立取得和释放逻辑引用。示例在同一个上下文内模拟两个请求。

```python
snapshot = store.resolve_snapshot([prefix_key])
if snapshot[prefix_key] is not None:
    with snapshot.retain(prefix_key) as first, snapshot.retain(prefix_key) as second:
        with store.acquire_read(first["kv"]) as a, store.acquire_read(second["kv"]) as b:
            assert bytes(a.view) == bytes(b.view)
```

快照不长期占用 worker 的分片或本机读窗口。`snapshot.retain(key)` 沿用快照内的不可变角色映射，仍经当前 reader 增加全局引用并在同一批目录查询中复查清单和依赖分片。缺页、部分成功、归还失败沿用 `retain` 的错误处理。准入后保存逻辑引用和本地页表，停止使用快照。若先前缺页而本次新发布了该页，应调用 `store.retain(key)` 取得实际胜出的版本。各进程独立解析并持有自己的逻辑引用，不能传递活句柄跨越租户、会话或命名空间轮换。离线清理仍要求全部进程先停止使用旧命名空间。

### 交叠请求共享一份只读清单

若连续准入的请求共享大量相同前缀，`HiSparseStore(..., live_manifest_bytes=N)` 可为同一进程、同一公共 store 中的活跃清单预留独立预算。参数优先于 `HISPARSE_LIVE_MANIFEST_BYTES`。N 为 0 到 `2**63 - 1` 的整数字节数，默认 0 关闭。每页按一次清单 GET 返回的序列化记录值字节计费，含角色映射和分块摘要表。预算不包括 Python 对象、调用方已有的准入快照、独立逻辑句柄及 KV 载荷。写入分块预算会影响此处能容纳的页数。

```python
shared = HiSparseStore(reader, 1 << 20, owner_client=owner, namespace=compatibility_id,
                       live_manifest_bytes=8 << 20, profile=True)
one = shared.resolve_snapshot([prefix_key])
with one.retain(prefix_key) as first:
    two = shared.resolve_snapshot([prefix_key])
    with two.retain(prefix_key) as second:
        assert first["kv"] == second["kv"]
        active = shared.profile_snapshot()
drained = shared.profile_snapshot()
```

1. 第一次 `resolve_snapshot` 只装配本次准入的只读角色映射。只有 `snapshot.retain` 成功增加分片全局引用并核对清单、全部依赖的目录存在性后，才能把正命中映射放入共享表。无空间时本次引用仍可用，已有活跃页保持原状。缺失页不入表。
2. 交叠的第二次准入可跳过已命中页的初次目录查询、清单 GET 和反序列化。它仍使用已认证 reader 独立增加全局引用并复查目录。数据读取依然按不可变版本申请物理租约。表内没有 worker 地址、可写映射、DMA 注册或读取权限。常规 `resolve` 和 `store.retain` 始终强查。
3. 最后一份参与共享的逻辑引用在发起远端减引用前移除该页。即使减引用失败也已停止共享，调用者仍须按 `IncompleteRelease` 重试。旧句柄重试不会移除后来建立的副本。已发给调用方的准入快照沿用原有不可变语义，完成准入后丢弃。持续 decode 直接使用已持有的页表，无新增逐步元数据 RPC。
4. 目录缺失、留存失败、强查发现映射改变会失效相关副本。两份待安装的同键映射不一致时拒绝冲突项并撤销它刚取得的引用。失效前生成的快照再次申请引用须强查比对。若复查时又发生失效，当前申请会释放已取得的引用并报错。命名空间离线清理先递增代次并清空共享表，拒绝旧代快照。仍须先停用所有引用和请求，并禁止在线覆写同一清单键或按时间跳过授权。
5. 公共 store 实例之间互不共享。切换身份、租户或命名空间时创建新会话。私有请求、交接快照沿用各自的授权边界。fork 后的子进程需要重新创建已认证 reader 与 store。仅串行请求没有跨准入复用机会，测试时应同时保留交叠组与无交叠对照。

## 确认与恢复

多个框架 worker 可能同时为同一前缀计算出 KV 和 indexer。每个写者先取得独立的候选，逐个分片写入。收齐全部分片后，owner 对同一页键执行一次带依赖的 NX 发布，返回实际入选的整份清单。SDK 按角色、摘要和长度核对候选。相同内容可以来自不同的操作 ID。两份计算结果不同时，框架继续用自己的请求私有数据。网络错误和不完整的收据会向调用方传播。

```python
roles = {"kv", "index"}
with store.prefix_candidate(prefix_key, roles=roles) as candidate:
    shards = {role: store.put(candidate.shard_id(role), payloads[role]) for role in roles}
    winner = candidate.publish(shards, required_roles=roles)
    if candidate.matches:
        with store.retain(prefix_key) as retained:
            assert dict(retained) == winner
```

候选暂存的分片仅供本写者本次发布使用。退出上下文后，未被清单引用的候选对象、意图与收据一并释放，已发布的公共引用可被后续清单复用。正常入选的页可用 `query_commit(candidate.publish_op_id)` 查询清单收据。已有的 `publish_manifest` 仍按显式操作 ID 检查不可变提交。

### 写者进程故障后的候选对账

可为公共 store 配置 `candidate_journal_dir`，在本机可持久保存的卷上为写者分配专用目录，权限为 0700。调用 `prefix_candidate` 时一次传入所有角色。SDK 在首次远端操作前以 0600 文件保存页键、尝试 UUID、角色集和存储域的摘要，并同步文件内容和目录项。正常退出时移除记录。该选项只在公共候选发布时产生文件 I/O，读路径和请求私有的 decode 行写回沿用内存路径。共享前缀低频写入的文件同步开销需计入发布时延。

恢复方核实原写者已退出、该候选已提交的 RPC 均已终止后，使用原租户、owner 端点、namespace、持久化配置及日志目录打开 store。对这个写者留下的每份记录执行以下调用。SDK 从 owner 查询获胜清单，保留其引用，清理本次尝试的其他分片并补齐清单收据。成功处理后删除日志，同一记录可重复对账。运维应按单写者隔离目录或逐个识别已停止的尝试，恢复过程可能与其他候选同时发布。

```python
from pathlib import Path

for record in Path(candidate_journal_dir).glob("*.candidate.json"):
    store.reconcile_journal_offline(record)
```

分片 RPC 超时且未观察到其提交收据时，SDK 保留暂存记录并传播原始错误，以供排空后对账。清单 NX 应答遗失时，上下文先重放同一不可变候选。仍无法确认或清理发生错误时，`IncompletePublication.candidate` 可用于重试 `close()`。未配置本地日志的部署可在写入前自行保存 `page_key`、`attempt_id` 和角色集，并在原写者及 RPC 停止后调用 `reconcile_candidate_offline(page_key, attempt_id, roles)`。集群没有从所有 KV 键枚举未完成尝试的自动清理器。单个实例硬停止且缺少尝试记录时，孤立暂存可能继续占用池空间。

### 按显式操作 ID 重放

每次对象写入依次记录不可变意图、载荷、完成收据，同一 op_id 绑定一个摘要和长度。`publish_manifest` 核对所有角色的收据，经 native NX 将清单和 nested keys 一起交给 master。并发生产等价前缀时返回胜出的引用。不同内容或同一 op_id 对应不同意图会抛出 `CommitConflict`。用 `required_roles` 传入框架本次模型的完整角色集合。

默认三键协议下，`query_commit(op_id)` 返回已确认的引用或清单，目录中尚无收据时返回 `None`。若提交应答遗失，保留源数据，先查询，再按原操作和原内容重试。清单条件发布与其操作收据是两次原生写入，期间其他请求已经可以读取完整清单。

`durable=True` 为数据、意图、清单和收据选择同步 `WRITE_THROUGH_L2_CACHE`，需要 owner 配置可写的 L2 后端；默认内存模式的恢复能力依赖存活的 worker 副本。两种模式用独立键域。读取时重新核对长度和 SHA-256，相同不可变对象的并发读者共享一次校验和物化。

使用 SFS 时，两个 worker 可以同时在同一挂载点建立 `datasystem` 目录，也可以为同一对象的不同版本并行建立对象分目录。已存在的目录可复用，同名普通文件或权限错误会返回失败。

持久部署中，worker 使用共享且可恢复的 L2，并将每个节点的 `rocksdb_store_dir` 放在跨重启保留的独立卷上，设置 `rocksdb_write_mode=sync` 和 `enable_l2_cache_fallback=true`。原位恢复保留原集群的 etcd 拓扑和 worker 自身的通告地址。启动日志应显示 `Restarted node, try recovery from local metadata store`。完成正常退群后重新加入会初始化该节点的元数据卷，整组缩容到零再重新建群需要另行恢复目录。持久层对象文件本身不能重建租户目录、发布次序或引用关系。

客户端和 worker 需一起更新。此历史版本中，HiSparse 的内存和持久模式均通过租户鉴权的严格 `QuerySize` 成批读取目录。每批查询 master，正常返回后，非空记录的正长度表示已登记，零表示 master 已确认缺失。目录故障会中断本次对账，保留候选日志供重试。框架随后读取并校验实际载荷；内存模式需要可读副本，持久模式还可按版本从 L2 取回。其他业务仍可调用原有的 `KVClient.exist` 查询副本状态。

## 向已授权的设备目标交付行

默认 `HiSparseStore(..., rh2d_mode="staged")` 沿用本机只读窗口。选择 `auto` 或 `required` 后，`store.acquire_device_read(ref)` 先验证不可变引用的作用域、长度和摘要身份，再向已认证 reader 的 `acquire_verified_device_read(key, size, digest)` 申请不透明源租约。集成方可通过构造参数 `device_read_provider` 提供使用本会话认证信息的适配器。公共页、请求私有页及接管快照分别沿用原访问边界。私有对象尚有租约时，释放、交接确认和回收必须等待。

provider 应在存储端确认访问权限、对象版本、长度及内容摘要，固定实际源缓冲并执行在途配额。目标由调用进程持有且具有明确的分配边界。provider 可实现可选的 `lease.prepare_destination(destination, stream=stream)`，在不提交传输的前提下核对或注册这次目标分配。注册由源租约持有，随租约释放。没有此方法的 provider 在获取源租约时应已清楚其支持的目标范围。随后的调用顺序为 `completion = lease.submit_gather(destination, spans, stream=stream)`、`visible_bytes = completion.wait_visible()`、`lease.release()`。每个 span 是源字节偏移、目标字节偏移和长度。provider 必须复核两端边界和会话权限。完成对象在传输排空且数据对指定消费流可见后返回整数，表示已交付的去重 span 总字节数。排空未确认时保留源租约与目标，释放失败的租约可重试。

支持多连接的 provider 可在租约类型上实现 `prepare_plan(destination, spans, *, stream=None)`。调用方先固定 span 顺序并保持其只读，随后用同一目标、span 对象和流调用 `submit_gather`。预检可验证每段边界、选择连接并预留注册，成功返回时尚未提交 WRITE。私有请求和交接快照的租约沿用同一接口。旧 provider 只实现 `prepare_destination` 时仍检查目标，两种预检均缺省时保持原有提交流程。预检拒绝权限或计划无效时，错误直接返回。

`store.supports_request_affinity` 为 True 时，框架可向传输适配器传递稳定的请求标识，使同一请求的小块选择同一连接。私有页和已领取的快照采用同一能力。公共或私有 store 上的 `device_read_stats()` 返回当前已认证 provider 的累计快照。开启多连接 provider 的 profiling 后，可在同一测量窗口前后取差，按连接比较 `posted_wrs`、`posted_sges`、`posted_bytes`、`completed_wrs`、`completed_bytes` 和 `cq_errors`。多个派生会话共享这些计数。staged 模式或缺少统计能力时返回空字典。物理端口归属还需结合同窗口硬件计数和站点映射核验。

源租约获取时的 `NotImplementedError` 表示源能力缺失，目标预检时的同一异常表示这次分配不受支持。两处均保证尚无 DMA 入队。调用方归还全部已取得的租约和注册后，`auto` 才能改走本机窗口，`required` 向调用方报告原因。权限、参数、版本和校验失败直接上报。进入 `submit_gather` 后，失败的操作向上返回，禁止在同一目标上自动重放。完成对象若能明确证明全部已提交的 WRITE 均已终止且目标可安全复用，调用方可报告失败并释放租约。超时、未知提交结果及可见性未确认时，继续隔离并持有源与目标，直至确认排空。本次交付提供 SDK 契约与 CPU 回归，现场 B089 及本次较新 DataSystem 原生 reader 均未内置 RTX 4090 D 的此项能力，硬件执行取决于安装的授权 provider。

### 单个目标上的多对象设备读

启用同期支持的 provider 后，`store.device_gather_limit` 返回单批最多能读的对象数量。返回 0 时保留已有单对象租约路径。调用 `store.gather_device_batch(items, destination, stream=stream)` 时，`items` 为同一作用域的非空 `[(ref, spans), ...]`，每个 span 为源字节偏移、目的字节偏移、长度。目标是一维字节视图。框架保留目标和流的所有权并串行化重叠访问。

SDK 校验作用域、已交接分片白名单、范围和目的区间互斥，持有私有请求的读保护，在本地预检失败时逐项归还。通过后调用一次 `provider.gather_verified_device_batch([(key, size, digest, spans), ...], destination, stream=stream)`。provider 负责验证源身份和内容、目标授权、实际分片、设备排空及消费流可见性。只有它同步返回与全部计划匹配的整数总字节数后，SDK 才释放保护。provider 抛错或返回错误总量时抛出 `DeviceGatherDrainError`，保留源保护、目标、流和计划，阻断本会话后续直读。调用方必须隔离未决资源，停止消费，不能回退或重试。进程恢复前需由平台确认设备和远端写入均已停止。

### 在 B 侧取得可读的源页

`leases, stats = store.acquire_reads_with_stats(refs)` 使用和 `acquire_reads` 相同的授权、窗口和归还规则。成功时只统计本次真正触发的 `native_calls`、`native_keys`、`materialized_bytes`、`native_ns` 和 `checksum_ns`。合并到已有租约的请求不会重复计量。即使有并发调用，也无需相减全局计数器。这些是 SDK 读缓冲和验证的工作量，跨机流量仍须核对传输端计数。

在内存池节点 B 运行源服务，reader 和 writer 均连接 B 本地 worker，并使用与请求相符的租户凭据和 namespace。公开前缀的分片引用取自已确认的页清单。服务先鉴别请求方和其允许读取的页，选择该作用域的 `scoped_owner`。知道对象键或摘要本身不足以取得权限。

下面的代码使用已有 SDK 接口，可在 B 的公开前缀会话内同步检查一页。`local_worker_id` 取自部署时确认的 B worker 目录身份，`ref` 为清单内的 `ObjectRef`。

```python
(size, worker_ids), = scoped_owner.locations([ref])
if size != ref.size or local_worker_id not in worker_ids:
    raise LookupError("owner page is unavailable locally")

with scoped_owner.acquire_read(ref) as source:
    view = source.view
    assert view.readonly and view.c_contiguous and view.nbytes == ref.size
```

`acquire_read` 使用 native `get_read_only_buffers`，在返回前以整页长度和 SHA-256 验证内容。租约在 B 的窗口按整页计费，并持有 native Buffer 及其只读字节视图。请求私有页必须使用原私有作用域；交接页只使用 `claim.store.acquire_read(claim.shards[role])`，保持票据白名单。目录位置仅供路由预检。在位置查询与取租约之间可能发生迁移，SDK 取得的只读视图也没有声明底层分配具有设备注册资格。

正式传输实现必须能够通过受支持的注册接口绑定 **这份** `source.view` 的底层分配，保持源端读取权限和实际传输期间的 pin。同步检查可以像示例一样退出 `with`。异步提交时由在途记录持有源租约、注册和目标分配，在 `wait_visible()` 确认设备工作排空且消费流可见后，先注销再归还源租约。发生超时、部分提交或可见性不明时，在途记录继续持有资源，直到 provider 确认排空。A 侧只使用控制描述和完成状态；可在独立进程分别核对 B 侧 `window_used`、A 侧 `profile_snapshot()` 的 `materialized_bytes` 和同一页的目录位置。现场证明直通还需要成功注册及数据链路计量。

B089 在单核 x86 虚拟机以两个独立 worker、两个客户端进程做过上述检查。使用已有 `43297f2c4` worker 制品，每个 worker 配置 128 MiB 共享内存。1 MiB 测试页在 B 占用一份 1 MiB 读租约，视图拒绝写入，释放后窗口归零且原视图失效。A 在 B 读前、持有中、释放后分别查询目录，三次均只见 B；A 始终零物化、零窗口，`required` 下原生设备读报告能力缺失。本地测试关闭 URMA，使用默认测试租户；跨租户认证、分配注册和 GPU 完成可见性留给双机环境验证。

## 窗口与线程

每个公共 store 及其派生的私有会话共享 `window_bytes`。预留写与读 pin 共同计费；`window_used` 和 `peak_window_bytes` 统计当前值及高水位。请求超额立即得到 `BufferError`，由上层分波。同一对象并发读取只占一次物理预算。调用方可以传入一个有界线程池运行 `prefetch(ref, executor=pool)`，它返回 future，预留发生在入队前；取消某个订阅会在本次传输排空后释放它的份额。已运行的读者通过 `ReadLease.release()` 或上下文退出归还。设备最后一次 DMA 完成后才能释放派生视图和租约。

读写预算锁只保护计数，物化锁只保护在途表；多个页的网络 I/O 及哈希均在锁外执行。并发订阅通过 Future 完成通知。ARMv9 上可将推理进程、传输线程池及内存绑定到 GPU PCIe 和主机网口相邻的 NUMA 节点。直接写 `begin_write` 的可写视图可以省去 `put` 对外部可变缓冲区做稳定快照的开销。提交开始后调用方须停止修改该视图。

SDK 窗口只计正在使用的载荷。本机 worker 释放 SHM 引用后可以继续缓存已读的副本；其原生分配上限由 `shared_memory_size_mb` 控制，`eviction_high_watermark_ratio`、`eviction_low_watermark_ratio` 控制后台逐出。部署预算还要包含 owner 的权威副本、SDK 传输池（`fast_transport_mem_size`）、元数据、设备插件 pinned staging 与进程其余内存。做容量验收时分别采 worker 实际 SHM、进程 RSS 和 SDK 高水位。使用 `HiSparseStore(..., profile=True)` 可经 `profile_snapshot()` 获取成功操作的纳秒累计耗时和载荷字节，其中包含读物化、读写摘要、owner 写入和写元数据。私有派生会话共享统计。默认关闭累计统计，显式返回每批统计的 `acquire_reads_with_stats` 和 `acquire_sparse_reads` 仍测量本次耗时。可用 `ENABLE_PERF` 构建 native perf 点，由 DataSystem 已有 access/transport 记录定位 SET、GET 和实际承载介质。

### 同一 reader 上合并多个请求的换入

每层先确定各请求的真实缺失行，把页表中已有的 `(scope, ObjectRef)` 按消费顺序交给 `store.acquire_scoped_reads`。这里的 scope 是持有该引用的公共 store 或 `private_request().store`。同一会话内的私有 store 共用 reader、读窗口和进行中的读取。可以调用 `store.shares_read_session(scope)` 做能力检查。不同会话、已认领的交接快照以及 `required`、`auto` 模式均沿用原有接口。

```python
from contextlib import ExitStack

reads = [(left.store, left_ref), (right.store, right_ref)]
leases = store.acquire_scoped_reads(reads)
with ExitStack() as held:
    for lease in leases:
        held.enter_context(lease)
    consume_synchronously([lease.view for lease in leases])
```

例中的同步消费者须在返回或抛错前确认设备访问全部结束。异步消费者持有租约直到完成，未知完成时隔离受影响的目标和租约。SDK 对每项验证命名空间、键、长度、摘要与持久化策略，并在原私有作用域登记活跃访问。全部通过后按不同对象预留一次窗口，对尚未读取的对象按 native GET 上限分批，逐个校验整页。返回顺序包括重复项，每个租约独立释放。失败时撤销本次预留和引用，其他订阅者继续持有自己的引用。只允许对尚未发起传输的窗口预留失败做拆分重试。

同一会话需要读取离散行时，改用 `store.acquire_scoped_sparse_reads(items)`。每项为 `(scope, ref, ranges)`，区间是源对象内的字节偏移和长度。沿用 `acquire_sparse_reads` 的校验策略和统计口径，返回按输入顺序排列的租约以及本次统计。每个私有作用域单独登记活跃读取，所有作用域都通过检查后才预留共享窗口。交接快照、已封存的写端、跨会话和直通模式均不能并入本批。

```python
items = [(left.store, left_ref, [(0, 576), (1728, 576)]),
         (right.store, right_ref, [(576, 576)])]
leases, stats = store.acquire_scoped_sparse_reads(items)
with ExitStack() as held:
    for lease in leases:
        held.enter_context(lease)
    consume_ranges_synchronously([(lease.view, lease.ranges) for lease in leases])
```

若支持区间读，且第一项为 `standard` 模式或 `sample` 模式未抽中的 `data3`，原始偏移 1728 对应紧凑视图中的偏移 576。分块校验或全页读取可能扩展实际区间，消费时要按返回的 `lease.ranges` 定位。相同版本且归一化区间相同的读取可共同使用一份物化结果，仍须逐项释放。一次 SDK 调用可能按键、大小、原生批量限制或全页回退拆成多次读取。对照 `native_calls`、`materialized_bytes` 与 `sparse_selected_bytes` 时，注意前两项仅计本批新取数据，最后一项包含重复消费。对比时固定校验策略和访问轨迹，关闭合批即可回退到各作用域独立读取。

配套框架在 `HISPARSE_SCOPED_READS=1`、批读已启用、纯 staged 且无进程热缓存时使用该接口。回放先固定 `io_workers=1`，按相同访问轨迹对照开关，核对 `read_scoped_batches`、`read_scoped_pages`、`read_scoped_window_splits` 和 SDK `read_native_calls`、`read_native_keys`、`read_native_ns`。合并只减少调用，实际取回的页数和字节依赖共享与驻留情况。并发或热点负载需与独立请求并行读另测。

### 私有尾页与回收

非持久化请求的完整尾页停止写入并排空所有设备写操作后，可以调用 `lease = private.store.begin_sealed_write(op_id, payload)`。传入非空、只读、C 连续的字节 `memoryview`。SDK 持有同一底层存储的独立视图，按实际字节数预留原窗口，省去分配新 `bytearray` 和整页 CPU 复制。调用方须独占写权，直到 `private.store.commit(lease)` 成功或 `private.store.abort(lease)` 返回，禁止通过别名、内存池复用或设备操作改写这页。只读视图本身无法阻止其他别名写入。

提交异常后租约仍持有窗口和源页。按原操作 ID 调用 `private.store.query_commit(op_id)` 对账，再重试原提交或在底层访问排空后中止租约。未完成的租约阻止关闭和 P/D 封存。这个入口不改变意图、数据、完成凭据或回收协议。旧 SDK 缺少此方法、仍在修改的尾页、公共对象及持久化请求继续使用普通 `begin_write` 和显式复制。

串行管理未满尾页的 worker 可在本地读取前调用 `private.store.check_local_access()`。已封存或关闭的请求会拒绝访问。此检查只覆盖调用时刻，不固定任何物理内存。调用方仍须串行执行本地消费、页替换、封存和关闭，交接前先排空本地写入并封存完整快照。普通对象用 `acquire_read` 或批读取得租约。

同步 `acquire_read` 只保留共享取数的完成通知，异步 `prefetch` 仍有可取消的独立 Future。对象写入保留既有的意图、载荷和完成收据顺序。单个对象的意图和收据复用同一份编码。私有回收先读取并验证意图，删除载荷和收据成功后再删除已确认的意图，省去最后一次重复查询。部分失败依然通过原请求重试。批量删除时使用 `private.close(batch_size=256)`，最大 500 项，单项与批量都拒绝活跃租约。

### URMA 完成通知的单独验证

两条分支均可以在加载本轮 native 库前单独对测试进程设置 `DATASYSTEM_CLIENT_URMA_EVENT_MODE=true`。默认关闭。B089 需重新构建并加载含该默认值读取逻辑的 native 库，单独更新 Python 文件无法改变轮询方式。变量会影响继承其环境的进程，worker 的命令行选项也可覆盖默认值。每轮用新进程，对客户端和 worker 分开核验实际模式。仅在设备支持 JFCE、重挂和完成通知时使用，先测试少量并发、空闲后突发、超时及释放。

先对比同一流量下专用完成线程的自愿切换、CPU 时间、唤醒至运行延迟和应用尾时延，同时记录空闲开销。整个进程的切换数除以墙钟时间得到每秒切换数，除以 task-clock 得到每 CPU 秒切换数。单凭汇总值无法将所有唤醒归因给完成线程。实际选择需兼顾完成延迟与 CPU。

## 跨请求合并 decode 封页

只对写满、已排空设备写入且所有别名已冻结的私有内存页使用 `private.store.commit_sealed_batch(leases, executor=None)`。同一进程内以 `sealed_batch_domain` 的相等性分组。它绑定根会话和私有凭据格式，不包含可跨进程传递的凭据。公共 store 没有这个入口，持久私有请求的分组标识为 `None`。

| 阶段 | 输入和处理 | 结果 |
| --- | --- | --- |
| 预留 | 每页一次 `begin_write`，或在设备写完后用 `begin_sealed_write` 借用连续只读字节 | 一份已计入窗口预算的 `WriteLease`，整批不再预留窗口 |
| 装配 | 1 至 256 个未结束租约。按租约身份排序加锁，以各自作用域和 `op_id` 生成键 | 同一请求内操作 ID 唯一，跨请求可重复，结果保持输入顺序 |
| 提交 | 每页生成摘要和引用。合批写 intent、合批读回并逐项比较、写数据。按原策略执行数据确认与 receipt 写回和回读 | 每项收到独立的不可变对象凭据。两键模式省去 receipt 写回及回读，`data3` 仍需写入端确认 |
| 完成 | 成功后统一结束租约，按序返回 `list[ObjectRef]` | 上层装入各自的私有页表。没有跨请求共享 manifest，也不改变公共前缀发布 |
| 失败 | 组内可能部分成功。逐项 `lease.store.query_commit(lease.op_id)`，核对作用域、操作 ID、长度、摘要，未确认则隔离或用同一 ID 和原内容重试 | 在所有提交任务排空后对剩余租约执行 `abort`。不能只凭部分结果发布整批或回收仍在使用的页 |

调用同步返回。兼容模式下，独立的调用者线程池可并行同一阶段的 NX，提交本身不能占用该池的线程等待子任务。默认使用逐键写和批量回读。`HISPARSE_NATIVE_NX_BATCH=1` 让每个分组在原生绑定中顺序执行固定节点 NX。封页租约中的只读载荷可借给该同步绑定，免去一次 Python 快照。由客户端写入 worker 的拷贝和 D2H 仍要单独计量。

在创建根 store 前设置 `HISPARSE_SEAL_MULTI_PUBLISH=1`，让两个及以上租约的封页组按阶段调用 `KVClient.set_immutable_group`。默认关闭，开启时优先于原生顺序 NX，不作用于历史页 `put_batch`。易失 P/D 交接的多条独立元数据也会调用该 API，不依赖此开关。固定 owner、键互异、1 至 256 项、非持久化是共同约束。`supports_immutable_group` 只检查本地绑定和固定端点。

`DATASYSTEM_IMMUTABLE_GROUP_MODE` 在每个 `KVClient` 首次分组提交或读取统计时生效，更改后创建新客户端。三种方式均保留每键 NX，普通 MSet、持久化、嵌套依赖的写入和单键提交不受影响。

| 模式 | 固定节点发布路径 | 失败处理 |
| --- | --- | --- |
| `native` | `SetImmutableGroup` 调用 MultiCreate、拷贝、MultiPublish | 原样返回服务端拒绝，适合负向测试 |
| `auto`（默认） | 先走 `native`。仅当本次所有键完整返回相同的 distributed master 不支持 NX MultiPublish 的明确拒绝，且具备批量绑定时，按原输入执行 `batch`。该客户端后续复用选择 | 部分成功、结果条数不符、未知错误、超时或失去应答均不触发切换。上层继续依照操作 ID 和记录内容对账 |
| `batch` | 直接调用 `SetImmutableBatch`，在同一固定节点逐键 `SetImmutableOnWorker`。适合已确认不支持多键发布的部署，省掉第一次分配、拷贝与拒绝 | 逐项检查状态。已驻留的部分成功项须按原操作继续核对，禁止把部分结果作为整组提交 |

`DATASYSTEM_IMMUTABLE_BATCH_WORKERS=1|2|4` 只控制上述 `batch` 路径。默认 1 同步进入原生批接口。2 或 4 在独立线程池按连续键分片，按输入顺序汇总，在所有任务结束后归还只读窗口。该线程池归客户端所有，fork 后需新建客户端。比较准入与封页 p99、CPU、排队和实际 RPC 数，避免与请求外层并发相乘。该模式仍有逐键 RPC，无跨键原子性。每键可见性依靠原 NX 与回读，P/D 仍需全部依赖就绪后才发布根记录。

用同一个写入客户端采集 `writer.immutable_group_stats()` 的前后差。`mode/effective/workers` 给出配置与当前选择，`group_calls/group_keys` 统计 native 提交尝试，`rejections` 统计触发自动切换的明确拒绝，`batch_calls/batch_keys` 统计 batch 分片提交。并发探测可能多于一次。它们均为绑定侧计数，不代替 worker RPC 统计。

B089 保留 distributed master 禁止 NX MultiPublish 的服务端约束，无需改变集群拓扑。默认部署依次用 `native` 验证明确拒绝且没有提交凭据，用 `auto` 验证拒绝后兼容提交和重放，再用 `batch` 验证省去首次拒绝。仅已有单主部署才设 `HISPARSE_TEST_SEAL_GROUP=single`。生产者和接收者均应升级客户端。

B089 的 Worker READ 由 `WorkerWorkerOCServiceImpl` 从已初始化的客户端服务取本节点地址，传给 RPC 基类。此地址用于核对物理租约的服务端位置。部署需升级 worker 并验证有效租约、错误位置和撤销后重取，不能通过跳过位置校验兼容旧 worker。

`write_multi_publish_calls` 统计分组写阶段的调用次数，协议内部仍可能多次通信。三键组成功时含三次分组写和两次元数据批量回读，两键组含两次分组写和一次元数据批量回读。对比 `write_*_set_keys`、`write_*_set_calls`、`write_*_verify_calls`、`write_confirm_bytes` 和 worker 访问日志。成功组在全局只记一次。跨请求 `scope_write_snapshot()` 按各自页数摊分共享时间和调用计数，整数余量按累计比例分配，字节量按实际对象计算。各请求从提交前开启统计，排空后合计方可还原整批计数。单请求摊分值不代表独占时延。

按组诊断可在 profile 开启时传入全新的空字典 `profile_out={}`，成功后读取本组的 `write_*_ns`、键数和调用数。可避免通过全局计数差值错误计入同时运行的历史发布或其他提交组。

原生验证入口为 `python -m unittest -v test_kv_cache_client.TestKVClientMethods.test_hisparse_fixed_owner_sealed_group`。固定节点、隔离测试命名空间，确认拒绝时无可见凭据，允许时同一操作可重放、冲突阻断且两请求互不覆盖。

## 缩短私有历史页的发布路径

两个开关独立，均默认关闭。在创建 `HiSparseStore` 前设置环境变量。先固定布局、每页字节数、写者数量、窗口、目录 owner、客户端和同一条请求轨迹，分别测试全关、只开其一、同时开启。共享前缀和同步持久化继续保留 intent、数据、receipt 三类对象。

| 开关 | 适用范围 | 可以减少的工作 | 完成边界 |
| --- | --- | --- | --- |
| `HISPARSE_PRIVATE_DATA_RECEIPT=1` | 新建的非持久化私有请求，包括逐行 `commit`、`put` 和 `put_batch` | 每个对象省一次 receipt NX、每组省一次 receipt 读回及其清理 | 各键 intent 已逐字节核对，数据已成功在固定 owner 完成不可变写入 |
| `HISPARSE_NATIVE_NX_BATCH=1` | `put_batch` 每个阶段的多键组 | 一组共享参数转换和一次 GIL 释放，减少 Python 调度 | 每个键在 C++ 仍单独调用 `SetImmutableOnWorker`，保留 NX、固定 owner、操作截止时间和逐键状态 |

```python
from concurrent.futures import ThreadPoolExecutor
from yr.datasystem.hisparse import HiSparseStore

store = HiSparseStore(reader, 64 << 20, owner_client=writer, namespace=epoch,
                      expected_owner_id=owner_id, profile=True)
request = store.private_request()
with ThreadPoolExecutor(max_workers=4) as writers:
    refs = request.put_batch([("layer-0", page0), ("layer-1", page1)], executor=writers)
placements = request.store.locations(refs)
assert all(size == ref.size and owner_id in ids
           for ref, (size, ids) in zip(refs, placements))
# 读租、网络访问和设备任务均结束后再回收。
request.close(batch_size=64)
samples = store.profile_snapshot()
```

`owner_id` 通过固定连接向目标 worker 单独写新探针，从目录读取唯一非空位置得到。不同基线可能返回集群 ID 或通告端点。不要从连接地址拼接 ID。重建集群后重新探测。指定 `expected_owner_id` 时，新私有格式的未知完成查询和 P/D 封存还会核对位置包含该值。未指定时只要求目录存在副本，验收仍应在首次跨节点读前逐项核对目标位置。位置查询需要目录读取权限。

### 两键私有协议与失败恢复

1. 先按操作 ID 条件写入 intent，记录包含键、长度、SHA-256 和持久化策略的完整 `ObjectRef`。同一组全部 intent 读回一致才允许写载荷，任何冲突都阻止本组进入数据阶段。数据键同时绑定操作 ID、长度和摘要。
2. 数据对象为该私有操作的完成凭据。写入结果不明时，保存原始 secret、操作 ID 和源字节，调用 `request.store.query_commit(op_id)`。SDK 在写入端读取 intent，检查引用作用域，再查目录大小和副本位置。缺少 intent、载荷或副本时返回 `None`，此时仍可能有操作在途。长度冲突、目录回复不完整、指定 owner 缺失和 RPC 错误均向上抛出。仅可用相同 ID 和相同内容重放。原格式通过目录确认，消费时按原保证校验。对 `data3` 还要在写入端批量读回、核对完整内容，重试对账和交接也遵循该规则。
3. 新请求的 secret 带 `dr1-` 标记，使用独立的 `private-d1` 作用域。恢复和接收 P/D 交接均按保存的版本识别，切换开关不会改写既有请求。旧版随机 secret 保持三键格式。持久化会话拒绝新格式。部署顺序为先升级所有读者、交接双方和回收程序的 Python SDK，再启用生产端。回滚时先停止产生新格式请求，排空并清理已有请求后再回退 SDK。
4. `seal_handoff` 对每份去重后的分片核对 intent 和目录，再封存原有 fence、快照和依赖。领取方在抢占 gate 前核对来源作用域、预约记录和快照摘要。ACK 或取消成功并排空后才回收。释放时先删数据，后删 intent。部分失败重试同一清单。未封存就崩溃的请求需要外部保存完整操作 ID 清单，重连只恢复键空间，不能自动发现所有待回收对象。

### 固定 owner 下按内容绑定的私有写入（实验接口）

适用于同一私有请求只有一个写者、每次提交增加少量独立字节的场景。正常路径仍使用两键或三键协议。启用前升级所有写者、读者、交接和回收端，设置 `HISPARSE_PRIVATE_DATA_RECEIPT=1`，以 `integrity_mode="standard"`、非空 `expected_owner_id`、固定写入端和 `durable=False` 创建根会话。仅新建的 `private_request()` 可以创建绑定。前缀共享、跨进程并发写、持久化和未冻结的窗口继续使用原协议。

```python
scope = root.private_request()
s = scope.store
lease = s.begin_bound_write("step12.layer7", memoryview(frozen_row).toreadonly())
# 在发起写入前，把 scope.secret 和 lease.op_id 登记到受保护的恢复清单。
try:
    ref = s.commit(lease)
except Exception:
    s.abort(lease)
    ref = s.query_commit(lease.op_id)
    if ref is None:
        raise
# 上层确认整步的依赖都已完成，才安装新引用。所有用户和设备完成后才退役。
scope.discard_batch([ref])
scope.close()
```

1. 调用者先排空生产者，冻结源缓冲区及所有别名直到 commit 成功或 abort 释放窗口。仅对只读、连续、非空的字节视图借用内存。只读视图自身不能阻止其他别名写入。
2. SDK 将作用域摘要、逻辑操作号摘要、长度和内容 SHA-256 编入 `lease.op_id`，保留 `hbd1:` 前缀。真实键仍为 `data3`。逻辑号在当前写者中只允许绑定一种内容，提交前再核对一次，确认后才可更新页表。退役后只保留逻辑号摘要以拒绝迟到重放，绑定表空间随本请求操作数增长，关闭后释放。该表不提供跨进程写仲裁。
3. 通过 `commit` 或跨作用域 `commit_sealed_batch` 提交。对绑定行只做数据 NX 和逐字节长度、完整摘要回读核验。每项省去一个 intent 的序列化、NX、读回及最终删除，纯绑定批次省去整个 intent 阶段。普通项仍先核对各自的 intent。跨作用域混批和多键发布均没有整批原子性。
4. `bound_ref(lease.op_id)` 可本地重建预计地址，普通 ID 返回 `None`，非法或外域绑定报错。预计地址不证明存在、完整性、写入确认或授权。读取方仍须核对租户、作用域、固定 owner 和实际载荷，导出和设备访问要持有有效租约。
5. 响应丢失时以真实 ID 调用 `query_commit` 或 `query_commits(op_ids)`。后者去重查询并按输入顺序恢复结果，缺失项返回 `None`，可能仍有在途写入。D1 检查目录和固定 owner，`data3` 对所有存在项批量回读并完整校验。异常须逐项查证，禁止安装未确认的引用。原写者可用同一逻辑号、同一内容重试。进程重启后用原 secret 恢复身份，按保存的真实 ID 查证及离线回收，禁止重新绑定。外部必须持有完整操作清单，不能仅靠 secret 枚举未封存对象。
6. 交接时先核对真实载荷，再将真实操作号写入原有 fence。等待终态并排空消费者后才清理。回滚先停止新绑定，按原凭据完成存量交接与清理，再回退旧版 SDK。绑定记录依赖该版本的身份解析，旧版仅按 intent 查找会漏掉它们。

`scope.discard_batch(refs)` 和 `scope.store.discard_batch(refs)` 每次最多接收 500 个同一私有作用域的引用，空批次无操作。调用者先等待远端和设备读取完成，排空本机缓存租约。SDK 在锁内检查活跃操作和冲突，冻结待删除 ID，释放锁后再校验身份和发送删除请求。已知的纯绑定组只需一次批量删除，普通组先查 intent，数据和收据全部删除成功后再删 intent。失败时保留待退役状态，以原引用重试。期间同一对象的新访问和交接被拒绝，其他对象可以继续读写。成功后相同批次可再次提交。

开启 `profile=True` 对比 `write_bound_objects`、`write_bound_bytes`、`write_bound_bind_ns`、`write_intent_set_keys`、`write_record_bytes` 和 `write_confirm_calls/bytes/ns`。绑定准备时间计入根会话，提交阶段另计。观察 `discard_batch_groups/ops/failed/retries/ns` 与前台等待、未回收字节峰值。比较同一批量、行宽和写并发下的普通 D1 与绑定 D1，在固定 owner 进程核对 RPC 数、确认字节及排空后的对象数。单键路径只减少元数据工作，仍需真实数据写入和完整回读。

### 固定 owner 的 Python 批量接口

`KVClient.set_immutable_batch(entries, *, durable=False)` 接收 1 至 256 个互异的 `(key, buffer)`，每个 buffer 为非空连续字节。原始缓冲区可变时先固定快照。成功返回 `None`，部分写入或未知结果时抛出异常。错误结果按输入索引报告。该接口没有跨键事务，也不自动比较已存在的数据，HiSparse 通过 intent 读回保证操作身份。依赖清单仍走带 dependencies 的单键接口。

需使用同一版本原生客户端构建新的 `libds_client_py.so`。已有 worker 和传输协议无需增加 RPC。通过 `writer.supports_immutable_batch` 检查绑定能力。旧绑定在提交前按单键 NX 执行，已提交的失败批次交给上层对账。普通 MSet 缺少本路径所需的固定位置和逐项条件写保证。给 `put_batch` 传入调用方维护的线程池时，SDK 在阶段内按小组并发，等待所有已提交任务完成后再归还窗口。无执行器时按序处理。写者多时应比较 CPU 开销、排队与吞吐，避免堆叠等量并发。

### 分段计时与核验

流水准入时，在每个请求首次写历史页前调用 `private.store.scope_write_snapshot()` 开始记录，首次返回空字典。历史批次成功排空后保存快照，decode 新增行和异步封页均排空后再取一次，按字段相减取得本请求的 decode 写入开销。它只累计同一个私有句柄中成功提交组的 `write_*` 指标，不回填之前的写入，不混入其他请求、共享写入或失败组。未开启 `profile` 时始终返回空字典。失败和重试分析请同时保留全局快照。

`profile=True` 后按阶段读取 `store.profile_snapshot()` 的累计增量。缺失字段表示该路径未执行。失败组保留已到达阶段的计数，成功的组数和字节数另计。表中六项索引与记录大小计数仅累计成功的对象提交组，含单次提交、批量提交和应用显式重放。查询已确认的收据不再计入。

| 指标 | 含义与核对方式 |
| --- | --- |
| `resolve_calls`、`resolve_keys`、`resolve_unique_keys`、`resolve_hits`、`resolve_ns` | 成功解析次数、输入页数、批内不同页数、其中命中的不同页数、目录与清单解析总时间 |
| `resolve_manifest_hits` | 成功解析中由本机活跃清单满足的批内不同页数。检查命中比例时按相同调用范围除以 `resolve_unique_keys` |
| `resolve_manifest_fetch_keys`、`resolve_manifest_fetch_calls` | 仍进入清单目录查询的去重键数、目录调用批数，每批最多 1000 项，含缺页。普通强查和快照解析均计入 |
| `resolve_manifest_get_keys`、`resolve_manifest_get_calls` | 目录判为存在后实际发起清单 GET 的键数和 SDK 批数。以上解析计数仅在整次解析成功后累计，原生 RPC 拆分另查 |
| `live_manifest_bytes`、`live_manifest_pages`、`live_manifest_rejections` | 前两项为当前共享表序列化字节和页数，需在逻辑引用仍活跃时采样。后一项为容量不足跳过安装的累计次数 |
| `retain_validation_calls`、`retain_validation_keys`、`retain_validation_ns` | 增加全局引用后复核目录的实际批数、键数和总耗时，含异常批次。全局增减引用时间单独核对，快照命中也必须执行目录复核 |
| `retain_snapshot_calls` | 未过期快照上的取得尝试次数，仍需独立增加引用和查目录 |
| `read_reservations`、`read_requested_refs`、`read_joined_refs` | 非空读预留次数、请求引用总数、其中批内重复或复用在途租约的引用数。含预取，计入预留成功后失败或取消的请求。最后一份物理租约释放后，后续读取需要重新取缓冲。实际 SDK 取数次数及键数见 `read_native_calls`、`read_native_keys` |
| `write_indexed_objects`、`write_indexed_bytes` | 带索引对象数及其源载荷总字节。分母可用 `commits` 和 `committed_bytes` |
| `write_chunk_count`、`write_chunk_table_bytes`、`write_chunk_base64_bytes` | 所有带索引对象的块数、单份原始摘要表字节之和、逐对象 Base64 编码后的单份表字节之和。逐对象计算尾部填充 |
| `write_record_bytes` | 全部对象写入的序列化 intent 与 receipt 记录值总字节。普通协议计两份，两键私有协议只计一份 intent。包括记录内的字段和表，不含外部键、数据对象、manifest 发布、交接、回读、传输协议与原生重试 |
| `write_checksum_ns`、`write_metadata_prepare_ns` | SHA-256 与引用装配、元数据编码和键构造 |
| `write_{intent,data,receipt}_set_ns`、`_set_calls`、`_set_keys` | 各阶段写提交至排空的墙钟时长、SDK 调用数和提交键数。并发时按已提交任务统计，实际 RPC 需核对 native 访问日志 |
| `write_{intent,receipt}_verify_ns`、`_verify_calls` | 批量 GET 与逐项比较用时、次数 |
| `write_queue_ns`、`write_task_ns` | 各任务排队与执行时间之和。两者可重叠，不能与阶段墙钟相加。串行时排队为零 |
| `write_native_batch_calls`、`write_native_fallback_groups` | 原生批量调用数、请求原生接口但绑定缺失的阶段组数 |
| `write_data_receipts`、`write_failed_groups` | 成功的两键操作数、失败的提交组数 |
| `commits`、`committed_bytes`、`write_metadata_ns`、`write_owner_ns` | 成功确认的对象与字节、成功组元数据和数据阶段墙钟总量。重放也计入提交量 |

例如 8 个不同操作的一次无重试整组提交，三键路径应为 24 个 SET 键和 2 次校验 GET，两键路径为 16 个 SET 键和 1 次校验 GET。打开原生聚批且无执行器时，对应 3 次和 2 次 Python 到原生批量调用。该差值不等于线上加速比。历史发布、持续 decode 新增行、P/D 与回收需分别取差值，并同时报告阶段墙钟、CPU、p99、失败组数和实际读写键数。

## 生命周期

- 共享页采用 TTL=0。清单的 nested keys 保留分片间的关系；`retain` 在本机注册会话取得额外的全局引用，同时验证必需分片存在。跨模块传递只读 `LogicalRef`，最后一个逻辑使用者调用 `release()`；失败后用同一个 handle 重试。物理 pin 独立于逻辑引用。
- `retain(page_key)` 确认页或分片缺失，或部分依赖未取得且成功归还本次已取得的引用时，抛出 `PrefixUnavailableError(page_key)`（继承 `KeyError`）。框架可以截断此次前缀并重算。全部键加引用失败也可能由 RPC 故障引起，调用方需处理原错误。目录回复不完整会抛出 `RuntimeError`。归还失败时 `IncompleteRelease.logical_ref` 持有待重试的引用。
- 私有 decode 页面使用 `private = store.private_request()`，通过 `private.store.begin_write` 或 `private.put` 写入，私有 scope 内读取。新旧版本应使用不同 op_id；所有消费者排空后可 `private.discard(old_ref)`，请求结束后 `private.close()`。同一会话有写入或读租在途时拒绝清理。P/D 转交使用下一节的单次票据；保留原始 secret 以恢复生产端清理。
- 公共池采用可管理的 namespace 轮换。上线新 epoch 指向新 namespace；调度方保存这一 epoch 的完整写入/发布 op_id 清单，包含失败、等价竞争和未发布操作。下线旧 epoch 后，等待所有客户端停止准入，排空网络/设备工作并释放全部逻辑、物理租约。此时旧 store 的 `purge_offline(op_ids)` 可回收整个 epoch，包含失败写入留下的意图。可先列发布 op_id，再列载荷 op_id。每次清理最后删除意图，应答遗失或部分删除可以用原清单重试。
- 异常退出的私有请求可用保存的 secret 与原操作清单重建 `store.private_request(secret).store`，在原进程与接管方均已排空后执行同样的 `purge_offline(op_ids)`。当前 SDK 的在线回收覆盖显式结束的私有页和读写租约。公共池自动跨 namespace 扫描、孤立写入探测、活动页的在线 TTL/容量 GC 仍需目录侧策略。未记录写入清单时，应为旧池保留容量直至运维完成恢复。

### 在持有读租约时借用本机共享映射

仅在隔离的可信进程和专用内存池中使用 `base, size, offset, guard = lease.shm_region()`。
它从 SDK 的共享映射表取得进程内基址和实际映射长度。有效数据起点为 `base + offset`，
长度为 `lease.view.nbytes`。同一映射可被多个对象共用，`size` 不保证是系统页大小的整数倍。
注册只读内存段时按真实映射去重并限制注册总量，不得向上扩展可访问范围。
此接口不继承 worker 的设备注册句柄，也不提供远端权限控制。映射不代表 CUDA 注册成功，
直接写 GPU 与通过双注册主存中转需要传输层分别验证目的地址、可见性和完成状态。不要将裸地址写入日志或作为跨进程句柄。
如果传输层不能隔离同一段中的其他对象，只能在允许共享整段的信任域中启用。

1. 先从对象所在节点取得完整的 `ReadLease`，再借用映射。老版绑定抛出 `NotImplementedError`，
   非共享内存、切片或边界不匹配会拒绝导出。普通读取不依赖该能力。
2. 传输层限制每次读取的对象范围。确认最后一次 DMA 完成且撤销后续访问后，才可释放对象租约。
   超时或完成状态不明时须隔离尚在使用的资源。释放后的租约调用该接口抛出 `RuntimeError`。
3. 注册缓存独立持有 `guard` 直至设备注销成功。它只保留进程映射，不能阻止对象空间复用，
   也不能替代读租约。关闭客户端前应排空读取并注销所有内存段。

## Prefill 与 decode 单次交接

prefill 和 decode 使用同一租户、namespace、写入 owner 和持久化级别。控制面为每次请求生成独有的高熵 `ticket`，仅向授权接收端传递。两端若须独立计算票据，用部署密钥对带长度的 namespace、bootstrap 端点和本次唯一 room/generation 做 HMAC。公开的地址与 room 编号不足以充当私有能力。每个接收代次还要生成自己的随机 `claimant`。两端在本次重试中分别沿用同一票据和同一 claimant。

| 操作 | 生效和回收条件 |
|---|---|
| `private.seal_handoff(ticket, shards, metadata)` | 使用 `store.private_request()` 新建的独占源 owner。源 D2H、提交和所有本地读写租约已排空。角色映射指向此 owner 的已提交版本；全部为公共前缀时允许空映射。metadata 是应用定义的 JSON 对象，可记录公共前缀键和有效行数。密封后源 owner 停止新的读写、丢弃和提前关闭。 |
| `store.claim_handoff(ticket, claimant)` | decode 侧在写入 owner 上用原生不可变条件写争抢单一接收权。得到 `claim.metadata`、`claim.shards` 和只允许读取清单内分片的 `claim.store`。同一存活的 store 与 claimant 可重试。其他接收会话被拒绝。 |
| `claim.ack()` 或 `claim.abort()` | 接收方先排空源快照的设备读取并归还租约。ACK 表示导入已完成，abort 表示接收失败且已排空。后续 decode 使用 `store.private_request()` 新建的独立可写代次。两种终态互斥，重复同一种结果是幂等的。 |
| `held = claim.adopt()` | 在同一接收会话中持有源对象的独立逻辑引用，保留原有只读访问与设备授权。与 ACK、abort 互斥。仅新 SDK 两端都部署且支持此协议时使用。 |
| `held.release()` | 停发和排空后归还引用及 Worker 授权，回收源域的全部版本、意图和收据。失败用同一持有者重试。 |
| `store.handoff_status(ticket)` | 返回 `missing`、`offered`、`claimed`、`acked`、`aborted`、`cancelled`、`adopted` 或 `released`。应用在调度回调中按截止时间和间隔检查，SDK 不启动后台轮询。 |
| `private.cancel_handoff(ticket)` | 尚未被领取时通过同一条件写门闩取消并返回 True。接收者已赢得领取时返回 False，生产端继续持有数据直至可见 ACK、abort 或接管回执。 |
| `private.finish_handoff(ticket)` | 在 acked、aborted、cancelled 后回收源对象及收据。遇到 adopted 或 released 只结束 P 本地的管理责任。清理失败可重试，进程重启后用保存的 source secret 和 ticket 恢复。 |

下面的调用按两个进程的执行顺序排列。实际部署用调度器或 bootstrap 通道通知接收方。

```python
private = prefill_store.private_request()
tail = private.put("tail-v1", b"abcd")
private.seal_handoff(ticket, {"tail": tail}, {"valid_rows": 1})

claim = decode_store.claim_handoff(ticket, claimant)
new_owner = decode_store.private_request()
with claim.store.acquire_read(claim.shards["tail"]) as lease:
    new_tail = new_owner.put("decode-v1", bytes(lease.view))
claim.ack()

if prefill_store.handoff_status(ticket) == "acked":
    private.finish_handoff(ticket)
# decode 完成、所有设备消费者排空后
new_owner.close()
```

网络调用超时后可以用原参数重试或查询状态。ACK 写入已成功但响应丢失时，生产端可根据写入 owner 上的终态清理。ACK 尚未写入时，源页保留。进程重启可用 `prefill_store.private_request(saved_secret).finish_handoff(ticket)` 重试已终止请求的清理。曾用原始 secret 开启可写恢复会话的源不再适合独占交接，可以将所需字节置入新的独占 owner。接收者崩溃且没有可见终态时，记录维持 claimed；墙钟过期本身无法证明设备访问已排空，SDK 不自动将这次领取转给其他进程。

### 多个私有域的领取顺序

每个子域调用 `seal_handoff(child, shards, metadata, parent_ticket=root)`，最后用空的私有分片映射发布根，根的应用元数据包含有序子票据及分片身份。D 先用 `claim_handoff(root, nonce)` 领取根，再通过同一存活会话执行 `claim_handoff(child, nonce, parent_ticket=root)`。根须仍处于已领取且未选终态的阶段。SDK 在写入子域领取记录之前检查本地会话和不可变交接记录顶层的父票据摘要，无须逐个子域重查根。根只允许一层子域。全部私有域接管并且公共引用与索引安装完成后才可 ACK 根。

此检查适用于双方使用当前 SDK 的可信部署。旧版 SDK 不检查新增字段，禁止混用。租户隔离和底层授权仍由 DataSystem 负责。单域交接可省略 `parent_ticket`，原编码不变。

首次源冻结结果未知时，P 的同一存活句柄保留原始冻结记录。用原票据执行 `cancel_handoff` 可补写未落盘的冻结记录和预约，再参与互斥取消。已有记录与源、票据、摘要冲突或源已由其他写者重新打开时停止，不删除对方记录。进程丢失且存储端没有任何冻结证据时，不能凭空恢复源清单。

### 跨私有域批量准入

vLLM 的每个独占页可能拥有不同的写入域。一个工作单元可合并同一请求的 1–256 个不同私有域。一个域内仍可有许多角色和对象。SGLang 已使用单一源时沿用单票接口。

```python
# owners 和 shards 按同一批随机票据索引，root 是独立的空私有域
entries = {t: (owners[t], shards[t], metadata[t]) for t in owners}
p.seal_handoffs(entries, parent_ticket=root_ticket)
root.seal_handoff(root_ticket, {}, {"parts": list(entries)})
received = d.claim_handoff(root_ticket, nonce)
claims = d.claim_handoffs(received.metadata["parts"], nonce, parent_ticket=root_ticket)
# 由框架校验角色、顺序、布局并准备读授权和 Indexer
held = d.adopt_handoffs(claims.values())
received.ack()
# P 已观察到根 ack，完成本地卸责
p.finish_adopted_handoffs(owners)
root.finish_handoff(root_ticket)
# 在 D 排空所有在途访问与授权后
d.release_adopted_handoffs(held.values())
```

- 超过 256 个域时上层按批切分。P 先处理所有子批，最后发布一个根。D 先领取这个根，全部子批完成后才确认该根。请求身份、子域顺序、引用摘要、布局和有效长度由上层校验。示例只展示 SDK 生命周期。
- P 批量验证已提交的回执或意图，合并冻结记录、归属预留以及回读。每个私有 offer 仍用单独的 `set_immutable(dependencies=...)` 保护引用。可选 `executor` 仅并行这些独立的发布操作，建议由调用者提供 2 或 4 线程的专用池。不要在同一个线程池内调用阻塞的 seal。失败也会等候已提交操作结束。
- D 每批一起读取 offer、终态及预留，校验父票据后发布领取记录。接管时联合读取各自的冻结清单，按最多 10000 键一组持有逻辑引用并校验存活，再按域拆开可独立释放的持有者。物理读授权和 DMA 排空由读传输层单独完成。P 核实各源的接管回执后可以批量结束原责任。
- D 批量退役前先确认同一根下本批所有域已排空，再关闭新读并释放物理授权。逻辑引用每批最多 10000 键，逐项保留失败键。依次删除 offer、中间记录、私有数据及其意图，合并写退役回执，最后清理冻结记录。私有数据清理每批最多 500 个操作。出错时使用原句柄重试，已释放项可重复传入。profile 中的 `handoff_decrease_calls`、`handoff_decrease_keys`、`handoff_release_batches` 和 `handoff_release_scopes` 分别记录返回的逻辑释放调用、尝试的键、完成的批与域。
- 多项易失元数据优先用 `set_immutable_group`，只有本地批处理绑定时用 `set_immutable_batch`，无相应能力时按键 NX。前者遵循 `DATASYSTEM_IMMUTABLE_GROUP_MODE`，后者在 C++ 逐键执行。两者都要逐项核对，不提供跨键事务。每次批量读取或提交也不等于一次底层网络请求。开启 profile 时分别观察 `handoff_group_sets`、`handoff_batch_sets`、`handoff_single_sets`、`handoff_record_keys` 和 `handoff_offer_sets`。
- 私有源锁或已领取句柄锁按稳定的进程内对象顺序取得。子域领取先锁根，不在注册表锁内发 RPC。接管回执部分成功或响应未知时，用同一会话、票据、nonce 与原句柄重试。已开始接管的句柄 `adoption_started` 为真，只可继续 adopt 并在确认后 release。若应用层收到部分结果，应逐项恢复并排空，退回未接管项，最后再结束根。不能用超时或任意新会话决定回收。
- 单源唯一依赖超过 10000 时，按 10000 键拆成中间不可变记录，各自持有子依赖，顶层只引用中间记录。取消或退役按顶层、中间层、原私有对象依次清理。分片不切割主 KV。源操作清单和角色映射仍需整体编码，内存及单记录大小需独立评估。升级交接双方和回收端后启用。回滚前先结束存量请求，尤其是带中间记录的超大源。
- `HISPARSE_PD_REUSE_COMMIT=1` 允许新建 D1 私有写者在 standard 模式、显式固定 expected_owner_id、同一进程、原始 ObjectRef 实例且已有完整写回校验时，跳过 P 冻结阶段的第二次整对象读回。仅适用于受信任的不可变存储，不能检测首次完整校验后相同长度的原地破坏。仍核对意图或绑定、目录长度和固定 owner，位置查询每次至多 64 个键。恢复句柄、反序列化副本、未知写入结果等保留完整检查。默认不开启。用 `handoff_reused_commit_bytes` 与 `handoff_reverified_bytes` 分离两种流量。标记只弱引用实际返回的对象，随本机操作记录退役，不缓存 KV 字节。

### 免复制接管私有历史

D 继续使用源 KV 时，用 `adopt` 代替上例中的导入和 ACK。P 冻结前先排空本地所有读写，D 可在领取后为本次允许的对象预先建立读租约。接管保留相同的 `claim.store` 和对象键，不重新写入历史数据。D 只在自己的新私有域追加。公共页仍由 D 独立解析和持有，不能依赖 `metadata` 中的前缀键保护数据。

```python
claim = decode_store.claim_handoff(ticket, claimant)
held = claim.adopt()
assert held.store is claim.store
# P 看到 adopted 或 released 后可以关闭本地源管理。
private.finish_handoff(ticket)
with held.store.acquire_read(held.shards["tail"]) as lease:
    assert bytes(lease.view) == b"abcd"
held.release()
```

- 接管按快照校验冻结清单，批量增加所选对象的逻辑引用，再执行固定写入端的不可变终态写。待接管对象仍处在交接清单的依赖内。接管阶段只查询控制记录和目录，不读 KV 数据。P 封存时原有数据确认开销仍需单独统计。
- `adopt()` 失败且 `claim.adoption_pending` 为真时，只能在原会话中重试同一调用。此时禁止进入 abort 或 ACK。未选择终态前可排空后 abort。多个分片的交接由上层协调，任一分片失败都不能把半张页表交给 attention。
- 直读物理授权独立于逻辑引用。先停止新提交，排空所有 DMA 和缓存借用、解除本地导入并退役授权，最后调用 `held.release()`。若存在活动 guard 或租约，调用会被拒绝。已开始回收的持有者只能重试释放。D 的读写对象、公共前缀和私有历史分别回收。
- 单次协议不自动转移执行权。D 崩溃、驱动排空未知、固定写入端不可用时隔离受影响会话，保留冻结清单，禁止依据超时重用票据或删除对象。回退版本前应先排空升级后的会话，新请求可保留原 ACK 路径。

每个已结束票据保留小型控制记录，防止迟到的领取或旧应答复活请求。轮换并停用整个 namespace、所有参与方都已停机或完成排空后，维护端用保存的票据清单调用 `store.purge_handoffs_offline(tickets)` 回收这些记录。尚未完成 finish 的票据会被拒绝。部分删除可按相同清单重试，旧 namespace 和票据停止复用。

## 不可变分片的区间读位置提示

重复读取同一分片的少数行时，可以只在消费侧 worker 暂存目录返回的位置。启用条件为独立受信空间、固定写入者、配套升级的两端 worker 和客户端、由应用维持的对象存续。要求强撤销、外部覆盖、未受控迁移或混用旧服务端的部署应保持关闭。TTL 只限制提示的寿命，不能替代租约、权限或存续保护。

| 消费端 worker 启动参数 | 行为 |
|---|---|
| `--hisparse_owner_hint_entries=4096` | 每个 Get 服务的有界直接映射表。默认 0 关闭，上限 1,048,576 个槽 |
| `--hisparse_owner_hint_ttl_ms=10000` | 目录查询成功后完成拉取时开始计时。命中不续期。默认 10 秒，至多 60 秒，0 关闭 |
| `--hisparse_owner_hint_trace=true` | 输出每批命中和未命中条目数。默认关闭，仅用于短期诊断 |

仅普通本机 worker 路由的主存分片 `hs1.<域>.m.data2.<操作>.<大小>.<摘要>` 及同格式的 `data3` 局部读取可用。完整键含租户，记录要求版本非零、无过期时间、非恢复记录、主位置与返回位置一致。排除持久化、整页、设备专用和流水线读。开启内置 RemoteH2D 的 worker 不使用该优化。提示保存有界的目录应答，不保存行内容、裸数据指针或注册令牌。

每次仍经本机 worker、鉴权和源 worker 读锁。命中项沿用现有传输。其余键合批查询，首次局部读仍跳过完整副本登记。源端在数据提交前拒绝旧版，消费端丢弃失败的提示，用原始区间在现有重试期限内重新定位。已提交且完成未知的传输不得仅凭位置失效重发。只从一次完整读后产生的本机副本取数应单独归类。没有完整副本不代表没有临时 SHM 消耗。

用相同对象在开关两侧分别重复读取不同区间，核对 A 的 QueryMeta、B 的 offset/size、字节摘要和 A 的完整副本数。另测混合批、同名删除重建、过期、整页对照和普通键回归。性能组关闭跟踪，分别记录查找、传输、校验、CPU、主存峰值与 p99。

### SDK 连续区间缓冲

原生读取器若声明 `packed_intervals = True`，每批回应必须提供 `compact_view(index, count)`，按请求顺序返回这些区间紧密相接的可导出缓冲。缓冲本身必须持有物理租约。SDK 先校验总长，读取 `data2` 时再核对每段在原页中的块摘要。成功后只暴露只读视图。多段可只预留一次有效字节。缺接口或校验失败时释放窗口并报错。原有分离缓冲仍预留临时拼接空间。分别统计 `sparse_contiguous_bytes` 和 `sparse_copy_bytes`，二者都不计入跨机实发字节。

### 同对象多区间 Get v1

先在隔离租户升级 worker、master、client、pybind、Python SDK 和读写端。默认保持原有逐段读取。确认本机路由支持 `KVClient.supports_packed_intervals()` 后，在独立 session 启用。该检查只覆盖本机绑定。所有参与远端的 worker 必须同版，旧 peer 缺确认时整批失败。

`KVClient.supports_exact_packed_intervals()` 表示本地 Python 及原生绑定支持向 worker 提交 `data3` 多段请求。协议仍为 v1，允许同批读取 `data2` 和 `data3`。必须先升级 A、B 两端 worker，再向真实 B 发一个 `data3` 的非连续双段读取，检查结果与位置。旧 worker 拒绝不认识的多段键，SDK 不重发到旧接口。仅测试每键一段会走普通读取，不能确认新能力。回滚前停止新写入，排空传输并清理已停用的独立命名空间，再降级。

在配套 Python 测试环境运行 `python -m unittest test_kv_cache_client.TestReadIntervalBatches test_kv_cache_client.TestKVClientMethods.test_hisparse_exact_packed_memory`。后一项使用原生 worker 检查两个 36,864 B 对象各三个非对齐区间，标准模式一次调用共取 86 B，259 个独立单字节片段分两批取回 259 B，全量抽样和严格模式各验证 73,728 B，同时检查 NX 已有同键异内容时拒绝提交。

```python
store = HiSparseStore(reader, 8 << 20, owner_client=writer, namespace=tenant_workload,
                      sparse_chunk_bytes=576, packed_intervals=True, profile=True)
leases, stats = store.acquire_sparse_reads([(ref, [(0, 576), (1728, 576)])])
with leases[0] as lease:
    assert lease.ranges == ((0, 576), (1728, 576))
    assert len(lease.view) == 1152
    # Finish the device copy before leaving the context.
```

示例假定 ref 是该命名空间中已按 576 B 建索引、大小超过 2304 B 的内存分片。也可设置 `HISPARSE_PACKED_INTERVALS=1`，构造参数优先。关闭用显式 false 或环境变量 0。切换前停止新任务并排空在途传输。持久化存储不支持显式开启。SDK 子请求沿用已选的读取器，普通读写不变。

- 上层提交原页偏移和长度。SDK 根据完整性策略计算对齐和区间并集，每个计划申请紧凑窗口。低层 `KVClient.read_intervals` 接受分散顺序并还原结果，重叠、无效长度、越界和重复的低层区间会失败。低层接口只搬运字节，消费 KV 请使用与部署策略一致的 SDK。
- 同一批存在多段键时用 `ReadPackedIntervals`。每键最多 256 段，每批最多 10000 段、64 MiB。不同计划重复同一键或遇整批预算时按计划切批。低层接口拒绝单个超限多段计划。HiSparse SDK 按区间数和字节预算拆成多批，额外预留紧凑拼接空间。任一批失败则整个计划失败。所有键各一段时使用原生单区间入口。区间与全页混合时分两组。
- A 使用完整本机副本或一次批量目录操作，跨分区可分发多个 RPC。位置提示只跳过查目录，B 仍按键核对版本并固定源。按 owner 分组，各发送一次 BatchGetObjectRemote。TCP 由 B 打包，URMA 用原始源 offset 和不带对象头的连续临时目的区。每轮最多 256 个源项，底层按每 WR 至多 13 个源 SGE 分组。RPC payload 仍经过本机 client 边界，不承诺全路径零复制。
- 仅当一次读取涉及多个远端 owner 时，可在 A 启动参数中试用 `--packed_read_parallelism=2`。默认 1，0/1 串行，每批最多 8 组并行。复用 BatchRemoteGet 线程池，线程池缺失时串行，提交失败由调用线程执行。 此版本还需启用 `--enable_worker_worker_batch_get=true` 才会建立该线程池。 诊断时启用 `--hisparse_owner_hint_trace=true`，检查 `Packed owner dispatch` 的分组数、成功入队数、并发上限及返回码。只有一个远端 worker 时，此选项不会增加链路数。
- 整批可见前验证版本、对象序号和分片长度，并按选定策略校验内容。仅在命中提示的 owner 明确回复版本失效时，对应组重新查目录并重试一次。保留其他组已取得的字节，等待本轮所有已提交任务返回后再处理失败。已下发且结果未知时停止复用目标，保留可能在用的源和目的，禁止自动重放。隔离后须按现场流程排空并重启相关进程。
- 诊断时用 `--hisparse_owner_hint_trace=true` 观察 A 的 `HiSparse packed keys=`、`hits/cold/owners`，用 VLOG 1 看 B 的 `HiSparse packed source keys=` 与 `dma`。计时关闭详细日志。核对 `native_calls`、`native_keys`、`sparse_ranges`、`materialized_bytes`、`sparse_contiguous_bytes`、`sparse_copy_bytes`、窗口峰值及归零。只有独立的端口和 CQ 证据能说明实际链路。
- B 端为外部设备直写 provider 准备数据时，可在 B 本地 SDK 使用同一协议。外部目的地址授权、设备 DMA、CQ 排空和设备可见性归 provider 管理。Get v1 自身不接收 GPU 地址、HIXL 读描述或流水线请求。

## 开发验证

在安装与源码匹配的 SDK 后，于仓库根目录执行 `python -m unittest discover -s tests/python -p test_hisparse.py -v`。该测试使用受控 KV fixture 检查失去提交应答、容量耗尽、并发条件写、取消订阅和回收重试。

仓库现有 Python 用例的 worker 配置生成后，从项目的 Python 测试工作目录运行 `python -m unittest test_kv_cache_client.TestKVClientMethods.test_hisparse_immutable_owner_and_nested_refs -v`。此用例经过 native client、worker 和 master，验证位置、重复提交及释放逻辑引用后的再次取回。

新增的 `python -m unittest test_kv_cache_client.TestKVClientMethods.test_hisparse_fixed_owner_batch_and_private_receipts -v` 需要重新构建对应版本原生绑定，检查批量参数、同键重放、冲突阻断、目录确认和读取字节。

### 请求级引用与批量回收

`snapshot = store.resolve_snapshot(keys)` 只返回只读元数据。先截断到最长连续命中，再用
`with snapshot.retain_group(hit_keys) as pages` 同时持有这批页。访问方式为
`pages[page_key][role]`。所有页一起释放时才使用此接口。相同依赖只加一次引用，
按最多 10000 键分批，加引用后重新检查每个对象与清单，失败时回滚。需要独立淘汰时调用
`held = snapshot.retain_independent(hit_keys)`。同一页键只返回一个 `LogicalRef`，各页按
`held[page_key].release()` 单独归还。跨页共享同一个分片键时退回逐页获取，保持各页的独立引用数。
仅保留一页也可用 `snapshot.retain(page_key)`。逻辑引用不固定物理地址，读取仍需持有读租约，完成后释放。

开启 packed 读取时，同键的不同计划可分轮与其他键合批。只在批数减少时重排，设置
`HISPARSE_PACKED_REORDER=0` 可在创建会话前关闭。通过 `read_reordered_calls_saved` 核实少发的批数。返回顺序、
校验范围和各自租约保持不变。`purge_offline` 只适用于已排空整个命名空间且有完整操作清单的维护期。
每次至多删除 1000 个键，先清理清单再清理对象，数据和回执成功后才删除意图。部分失败用原清单重试。
