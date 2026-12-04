# MeterGW 性能压测、瓶颈定位与架构权衡报告

本文档完整记录 MeterGW 在开发与调优过程中的所有可复现量化实验、三层扩展矩阵（Gateway × Redis × Worker/MySQL）、真实踩坑发现，以及本机压测与云上生产环境的边界分析。

> 所有实验脚本均位于 [`scripts/bench/`](scripts/bench/)，测试环境：Windows 11（32 逻辑核）、Node.js v24、Docker MySQL 8.4 / Redis 7 及原生 Windows MySQL 9.6 / Redis 5.0 移植版。

---

## 一、7 项核心机制与演进基准（Exp 1 – Exp 7）

| 实验 | 验证目标与场景 | 核心实测结果 | 关键工程结论 |
| --- | --- | --- | --- |
| **Exp 1** | 50 并发 × 10s 全链路 SSE 代理吞吐（Docker Redis 7 + MySQL 8.4） | Baseline（同步直连 MySQL）`91.4 QPS / P99 1088ms` → Phase 2（Redis 缓存+异步流）`865.8 QPS / P99 107ms` → 最终版（`undici` 连接池 + `EVALSHA` + 并行查缓存）**`2,007.1 QPS / P99 55ms`**（零错误；纯 Lua 限流拦截 `5,967 QPS / P99 14ms`） | 去掉 WSL2 虚拟网卡转发损耗后，原生单实例可达 **`4,122 QPS / P99 24ms`** |
| **Exp 2** | 200 并发瞬间抢占仅够 10 次请求的预算（`8,120` 微元） | 严格 **`HTTP 200=10 / 402=190 / Other=0`**，账本 `10` 条，DB 与 Redis 余额一致（`7,258` 微元），**`0` 透支、`0` 重复扣费** | 单次 Lua 原子预扣 + MySQL 唯一索引双闸门幂等闭环有效 |
| **Exp 3** | 50 慢客户端订阅 ~156 MB 大块 SSE 流并暂停消费 4.5s | `50/50` 超时安全掐断，V8 `heapUsed` 峰值仅 **`40.1 MB`（增量 `+10.6 MB`）**，RSS 增量 `+23.4 MB`，`/health` 零阻塞 | 检测 `res.write() === false` + `drain` 超时掐断是防流式 OOM 的硬底线 |
| **Exp 4** | 50 万行 `request_logs` 深分页（`OFFSET 400,000 LIMIT 20` vs 游标） | **`369.63 ms → 1.05 ms`（351.6x，-99.72%）**，返回 20 行 ID 完全一致 | **真实踩坑**：MySQL 8.4 混合序复合索引 `(tenant_id ASC, created_at DESC, id DESC)` 上，元组比较 `(created_at, id) < (?, ?)` 会退化为 `type=ref, key_len=4`（358ms）；必须展开为 `(created_at < ? OR (created_at = ? AND id < ?))` 才能触发 `type=range, key_len=19, Using index condition`（ICP） |
| **Exp 5** | 会话亲和 + 主节点故障切备熔断 + 客户端中途断连 + `/metrics` | 同 `X-Session-Id` 100% 命中同一节点（KV Cache 命中 `7/8`）；主节点 5 次 `500` **5/5 首包前无感切备**并跳开 `OPEN`；客户端收 2 块后强断，立即 abort 上游、记 **`499`** 且 **`0` 误熔断** | 客户端异常（4xx / 断连 / 背压超时）绝不可计入上游熔断失败；`504/524` 禁止自动重试防双倍计费 |
| **Exp 6** | 限流算法演进：ZSet 滑动日志 vs O(1) 加权滑动窗口（1,500 reqs/窗 + 3 类流量精度仿真） | 单 Key Redis 内存 **`557.0 KB → 288 B`（-99.95%）**，Lua P99 **`3.41 → 1.58 ms`（2.2x）**；常规泊松流量（130 RPM × 5m）偏差仅 **`-2.40%`**（60s 峰值 `102/100`）；第 59.5s 边界突发峰值 **`1.5x`**（优于固定窗口 `2.0x`）；早突发后静默保守误拒仅 **`1.50%`** | 资金安全由 Lua 余额扣减兜底（0 误差），限流定位是流量整形：用常规 <3% 误差换 O(1) 内存与零 `ZRANGE` 阻塞是高性价比权衡 |
| **Exp 7** | 预扣 Token 估算权衡（直连真实上游 `auto/deepseek-v4.1-flash`，5 类语料 18 组 Ground Truth） | 朴素 `len/4` 低估率 **`88.9%`**（中文最低仅 `0.26x`）；粗暴 `len*1.0` 假 402 误拒率 **`54.4%`**；校准后 O(N) 分字符集加权（`1.15x` 安全冗余）将**低估穿仓率压至 `0%`**、假 402 误拒率降至 **`20.6%`**，16K 字符耗时仅 **`0.24 ms`** | 实测发现真实上游存在 ~50 tok 固定会话模板开销与 ~240 tok `tools` 包装开销，单遍 `charCodeAt` 扫描避免 BPE 分词阻塞事件循环 |

---

## 二、同口径三维扩展矩阵（网关副本 × Redis 拓扑 × Worker 分片）

### 2.1 无上游瓶颈同口径对照（8 个独立 Mock 上游 + 8 独立租户 + 1 独立 Worker `SHARDS=6` + 原生 MySQL 9.6）

消除 2 个 Mock 上游的自身吞吐限制后，原生单机 Redis 与原生 3 主分片 Redis Cluster 的真实横向扩展曲线如下（全链路 `stream=true`，**全程 `0` 报错、`0` `CROSSSLOT`**）：

| 网关副本 | 原生单机 Redis (`6380`) | 原生 3 主分片 Cluster (`7101/7102/7103`) | Cluster 相对单机收益 |
| :---: | --- | --- | --- |
| **1x** | `2,871 QPS` · P99 `35ms` · Redis `93k/s` · MySQL `5,459 rows/s` | **`3,181 QPS`** · P99 **`28ms`** · Redis `97k/s` `[89k/4k/4k]` | 持平略优 |
| **2x** | `5,152 QPS` · P99 `56ms` · Redis `133k/s` · MySQL `2,724 rows/s` | **`5,632 QPS`** (`1.77x`) · P99 **`36ms`** · Redis `156k/s` `[76k/3k/77k]` | `+9% QPS`，P99 **`-36%`** |
| **4x** | `6,032 QPS` · P99 `189ms` · Redis `152k/s`（**单核触顶**）· MySQL `2,283 rows/s` | **`8,633 QPS`** (`2.71x`) · P99 **`42ms`** · Redis `229k/s` `[59k/103k/67k]` · MySQL **`3,813 rows/s`** | **`+43% QPS`**，P99 **`-78%`** |
| **8x** | `6,729 QPS` · P99 `494ms` · Redis `158k/s`（**完全锁死**）· MySQL `1,818 rows/s` | **`10,636 QPS`** (`3.34x`) · P99 **`169ms`** · Redis **`280k/s`** `[64k/128k/87k]` · MySQL **`2,723 rows/s`** | **`+58% QPS`**，P99 **`-66%`** |

> 注：在纯数据面峰值压测中（8 网关 + 原生 3 主分片 Cluster + `W=1`），单机本机最高实测到 **`14,259 QPS（P99 45ms，114,068 / 0）`**。

### 2.2 Worker 分片与单流对比（`BILLING_STREAM_SHARDS=1` vs `6`，8 网关 + 1 独立 Worker + 原生 3 主分片 Cluster）

| 演进阶段 | 数据面 QPS | P50 / P99 | MySQL 实时落库速率 | 瓶颈成因与解决 |
| --- | ---: | --- | ---: | --- |
| 初版（单流 `SHARDS=1` + 批内串行 `for ... await` 结算） | `14,259` | `28 / 45 ms` | `423 rows/s` | 每批 100 条串行发 100 次 `SETTLE_RESERVE_LUA` RTT |
| 批内改 `Promise.all` 并发结算（`SHARDS=1`） | `13,709` | `31 / 49 ms` | **`1,034 rows/s` (2.4x)** | 消除批内串行 RTT，但单条流串行写库 |
| 租户分片流 `stream:billing:{s:tenantId%6}` + 并发结算（`SHARDS=6`） | `12,724` | `47 / 67 ms` | **`4,719 rows/s` (11.2x)** | 6 条分片流各自绑定独立消费协程，同一 `tenantId` 永不同时出现在两个 MySQL 事务中，彻底消除 InnoDB 热点行锁争抢 |

---

## 三、三层容量模型与架构铁律（`Gateway × Redis × Worker/MySQL`）

1. **吞吐木桶公式**：
   - **短时洪峰承压（用户侧 QPS / P99）** = $\min(\text{Gateway 总容量},\ \text{Redis 集群总容量})$
   - **长期稳态吞吐（队列不无限积压）** = $\min(\text{Peak QPS},\ \text{Worker 消费速率},\ \text{MySQL 落库上限})$
   - Redis Stream 将在线延迟与离线落库解耦：即便 MySQL 短时追不上洪峰，数据面依然零报错稳在万级 QPS。
2. **反直觉发现：Worker 并非越多越好（倒 U 型曲线）**：
   - 若每个网关副本自带 1 个竞争 Worker（8 网关 = 8 个混部 Worker 抢同一批租户），MySQL 落库速率因 InnoDB 行锁争抢反而从 `3,391 rows/s` 跌至 `450～893 rows/s`；
   - **正确解法**：网关通过 `DISABLE_BILLING_WORKER=1` 保持纯无状态扩缩容，独立部署 Worker 并按 `tenantId % K` 分片隔离消费。
3. **Worker 分片必须与 Redis Cluster 配套**：
   - 在已饱和的单机 Redis 上开 `SHARDS=6`，6 条消费流与数据面抢同一颗 Redis 单核，P99 从 `189ms` 恶化至 `512ms`；
   - 配套 3 主分片 Cluster 后，MySQL 落库暴涨 **5x**，同时数据面 P99 仍稳在 `42～101ms`。
4. **2 号分片残余热点定位**：
   - 3 分片负载为 `[64k / 128k / 87k]`，2 号分片偏高是因为全部请求共读只读配置 `model:mock-gpt-4o-mini` 与全局集合 `reserve:active_tenants`；进一步破万可对只读模型配置加短 TTL 本地缓存、并将 `reserve:active_tenants` 改分片 Set。

---

## 四、本机压测 vs 真实生产环境的 5 大差异与破万演进路径

| 维度 | 本机压测 | 真实云上生产环境 |
| --- | --- | --- |
| **核心瓶颈形态** | 0ms Mock 测的是网关 CPU + Redis **短平快 QPS 极限** | 真实 LLM 耗时 5～60s，核心瓶颈转为**海量并发 SSE 长连接数**（如 200 QPS × 20s = 4,000 活跃连接），背压、499 断连止损与优雅停机成为生命线 |
| **网络与 TLS** | 本机明文 HTTP 回环 | 公网 HTTPS 上游，TCP+TLS 握手耗时 100～200ms，`undici` Keep-Alive 连接池复用收益远大于本机 |
| **负载形态** | 3 chunks 短响应、均匀租户 | 16K～128K 长上下文 + 数百 chunk + 头部 1% 热点大租户倾斜 |
| **持久化与观测** | 关 Redis 持久化、单机混部抢核 | 独立主机部署 + Redis AOF/主从复制 + MySQL 真实 fsync + 异步日志采集 |
| **超越 10,000 QPS 演进** | 受限于单机 28 进程混部与单 MySQL 落库（`~4,700 rows/s`） | ① `request_logs` 拆至 **ClickHouse / Kafka**（50 万行/秒），MySQL 只留账本或按租户分库；② 单个超万 QPS 大租户引入**网关本地额度租约（Local Quota Leasing）**，打破单 Redis 分片上限 |

---

## 五、与 New API（`QuantumNous/new-api`）的实测正面对决与客观对照

### 5.1 真实 5–60s 左偏分布长流式正面对决（同机原生 MySQL 9.6 + 原生 Redis + Go 超理想上游）

模拟真实 LLM 推理耗时（`5s–60s` 左偏分布 `Beta(5.0, 1.8)`：众数 ~48s、中位数 ~43s、首包 20ms、每 500ms 吐 1 个标准 OpenAI SSE chunk），在相同单机原生 MySQL 9.6 + 原生 Redis 底座下，单进程 **MeterGW（Node.js 1 核）** 与单进程 **New API（Go 吃满多核）** 各维持 `1,000 / 3,000 / 6,000` 同时在线流式长连接 60s：

| 同时在线 5–60s 长流 | MeterGW（单进程 Node.js / 1 核） | New API（单进程 Go / 多核） | 实测结论 |
| :---: | --- | --- | --- |
| **`1,000` 并发** | **`0` 错** · 完成 `928` · `1,952 chunks/s` · **TTFT P50 `22ms` / P99 `35ms`** · **RSS `296 MB`** | **`0` 错** · 完成 `928` · `1,934 chunks/s` · TTFT P50 `524ms` / P99 `549ms` · RSS `363 MB` | 吞吐完全打平；MeterGW 首包零缓冲快 500ms、更省内存 |
| **`3,000` 并发** | **`0` 错** · 完成 `2,756` · `5,851 chunks/s` · **TTFT P50 `23ms` / P99 `100ms`** · **RSS `395 MB`** | **`0` 错** · 完成 `2,757` · `5,786 chunks/s` · TTFT P50 `523ms` / P99 `534ms` · RSS `955 MB` | 吞吐完全打平；MeterGW 内存仅为 New API 的 **41%**（~50 KB/流 vs ~300 KB/流） |
| **`6,000` 并发** | 单核过载（完成 `3,742`，P99 飙至 `7.0s`，RSS `511 MB`） | **`0` 错** · 完成 **`5,465`** · `11,466 chunks/s` · TTFT P50 `523ms` / P99 `550ms` · RSS `1,882 MB` | 单进程极限 Go 多核完胜；MeterGW 需 2 个无状态副本（合计 ~790 MB 内存，仍不到单进程 New API 一半）稳扛 6,000 条 0 错 |

> **HTTPS HTTP/2 多路复用实测补充**：使用自签名 TLS Go HTTP/2 上游（`https://127.0.0.1:4902`）复测 MeterGW（`allowH2: true` + `pipelining: 100` + HTTPS `idempotent: true`，解决 `undici` v7 `client-h2.js:197` 默认禁止 `POST` 多路复用的坑）：`1,000` 并发长流仅占 **`10` 条上游 TLS 连接**（`0` 错、TTFT P50 `23ms` / P99 `38ms`、RSS `269 MB`）；`3,000` 并发长流仅占 **`30` 条上游 TLS 连接**（`0` 错、TTFT P50 `27ms`、RSS `363 MB`），上游 TCP 连接数直降 **99%**。

### 5.2 架构定位对照

- **New API 的优势**：Go 单进程天然多核，单进程稳扛 6,000+ 长流并发；支持 **40+ 厂商协议适配**、绘图/语音/Realtime、支付充值、兑换码与成熟商业社区。
- **MeterGW 的聚焦深度**：不做大而全的多厂商翻译，专注 OpenAI 双协议 + DeepSeek 思考流零篡改透传（支持 `undici` HTTP/2 ALPN 多路复用），在**极低首包附加延迟（+2ms）与长连接内存效率（~50 KB/流）**、**多副本强一致防透支（Lua 原子预扣 + Stream 分片持久化 + 唯一索引幂等 + 超时补偿）**、**慢客户端 SSE 背压防 OOM**、**Rendezvous Hash KV Cache 亲和**与 **50 万行 ICP 游标深分页**上做透了每一条失败路径与量化验证。
