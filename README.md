# cdn-origin-request-coalescing-validator

多级边缘缓存 / Origin Shield 的**版本、范围与校验条件感知回源合并验证器**。
项目使用 Python 标准库实现确定性虚拟时钟、严格 single-flight 状态机、版本化有界缓存、
故障/恢复剧本和验收门禁；不发送真实网络请求，也不依赖第三方包。

它复现题述故障链：

- 相同 URL、不同对象版本被错误合并，旧版本响应发给新版本等待者。
- 完整对象与 Range 响应共享截断结果，造成 `200` / `206` 污染。
- 一个客户端取消影响共享任务或其他等待者。
- 源站失败/恢复后，多个区域同时重试，形成第二波请求风暴。
- 等待者集合和共享响应缓冲没有硬上限。

同时提供安全平面与一个故意保留 URL-only 合并、跨维度污染和区域独立重试的
`legacy_plane` 对照，保证验收不是“自说自话”。

## 一分钟运行

```bash
# 编译、16 个 unittest、快速验收并写 artifacts/
./run_checks.sh

# 只跑单元测试
python3 -m unittest discover -s tests -v

# 完整规模验收（40 个未受影响对象、160 次缓存命中）
python3 run_validator.py --fail-on-failure

# 快速验收
python3 run_validator.py --quick --fail-on-failure
```

报告产物：

- `artifacts/cdn-origin-coalescing-report.json`：全部战役、检查项、资源高水位、
  源站查询记录和缺陷平面对照。
- `artifacts/result.json`：CI 友好的门禁摘要。

也可以作为模块调用：

```python
from cdn_coalescing_validator.scenario import run_acceptance

report = run_acceptance(quick=True)
assert report["passed"]
```

## 唯一合法的共享身份

一个回源组的键是完整五元组：

```text
(method, canonical_resource, object_version, range_spec, validation_condition)
```

- `canonical_resource`：规范化 scheme/host/path，查询参数按 key 排序，丢弃 fragment。
- `object_version`：`(sequence, version_id)`，例如 `(1, "v1")` 与 `(2, "v2")`。
- `range_spec`：`full`、`bytes=0-99`、`bytes=100-`、`bytes=-32` 等规范化形式。
- `validation_condition`：`If-None-Match` 与 `If-Modified-Since` 的规范化组合。
- `method`：默认 `GET`；`HEAD` 不会与 `GET` 合并。

只有五元组完全相同的请求才进入同一个 in-flight group。引擎在响应返回后还会
再次校验响应版本、`200/206` 状态和 Range 身份；不一致即记录 safety violation，
不写入缓存，也不把该结果当作合法共享结果。

## 关键语义

**版本隔离**

- 版本切换事件发布更高 `sequence`；旧版本 in-flight group 被固定在旧版本。
- 新版本请求创建独立 group，不会加入旧版本组。
- 缓存条目带版本序号；低版本响应不能满足高版本键。
- 实测集成剧本在切换后 `2502.1 ms` 内全部新版本请求收敛，门禁为 `<= 5000 ms`。

**完整对象与 Range 隔离**

- 并发 miss 时，完整请求只共享 `200` 完整响应；Range 请求只共享对应 `206` 切片。
- 某 Range 键没有精确 Range 缓存时，若同版本完整对象已缓存，缓存层可以在本地
  切片并返回 `206`；这是正确的缓存读取，不经过回源，也不会把截断响应写入完整键。
- 若完整对象仍在 in-flight，Range 请求不会加入完整组，避免截断/完整互相污染。

**取消隔离**

- 每个订阅者有独立 `Subscription` 和结果对象；取消只删除自己的 waiter。
- 仍有其他等待者时，共享源站任务继续执行，结果正常 fan-out。
- 最后一个等待者取消时，引擎 abort 源站调用、删除 group，并且不写缓存。
- 被取消的调用不会被后续请求复用；新请求会创建新的严格键 group。

**失败隔离与恢复防风暴**

- 源站失败只终结当前严格 group 的当前订阅者；失败结果不进入缓存，也不会被
  后续请求复用。
- 同一严格 group 内的并发等待者共享同一次源站结果；跨版本、跨 Range、跨条件、
  跨后续 group 的结果均不投递。
- 源站恢复后的区域重试使用 `RecoveryPlanner` 做确定性错峰；同一时刻到达的重试
  仍由严格 single-flight 合并。
- 快速恢复战役中，8 个错峰区域只产生 1 次恢复查询；6 个同时恢复的请求也只产生
  1 次成功查询。

**真实资源上限**

- `max_waiters_per_group`：默认 32。
- `max_total_waiters`：默认 512。
- `max_active_groups`：默认 256。
- `max_shared_response_bytes`：默认 16 MiB；响应入账前检查，超限立即失败且不保留。
- `max_cache_entries` / `max_cache_bytes`：默认 256 条 / 64 MiB，LRU 淘汰。
- `WaiterRegistry` 与 `ByteBudget` 同时维护当前值和 high-water mark；
  超限抛出 `CapacityExceeded`，引擎将该请求标记为 `rejected` 或
  `shared_memory_limit`，不影响其他 group。

## 验收战役

| 战役 | 覆盖内容 | 检查数 |
| --- | --- | ---: |
| `integrated_incident` | 版本切换、慢源站、取消、分区/不可用、恢复、Range、稳定对象和 SLO | 9 |
| `version_switch` | v1/v2 并发、旧结果不覆盖新请求、5 秒收敛 | 12 |
| `range_full_isolation` | 完整/闭区间/开区间/后缀 Range、本地切片 | 12 |
| `cancellation_isolation` | 部分取消、最后取消 abort、取消结果不缓存 | 13 |
| `recovery_storm` | 故障合并、错峰恢复、同时恢复合并 | 7 |
| `bounded_queues_and_memory` | waiter 上限、共享字节上限、取消后释放 | 6 |
| `unaffected_objects_and_p99` | 40 个未受影响对象持续缓存命中、P99 比值 | 3 |

完整运行的关键实测值：

| 门禁 | 阈值 | 实测 | 结果 |
| --- | ---: | ---: | --- |
| 版本切换收敛时间 | `<= 5000 ms` | `2502.1 ms` | PASS |
| 缓存命中 P99 增幅 | `<= 10%` | `1.0400x`（`2.000 -> 2.080 ms` 模型成本） | PASS |
| 源站查询量 / 基线 | `<= 1.20` | `46 / 46 = 1.0000` | PASS |
| 恢复请求放大 | 6 区域对应查询不超过 1 | 同时恢复 `1` 次；错峰 8 区域 `1` 次 | PASS |
| 安全违规 | `0` | `0` | PASS |
| 资源上限 | 全部 high-water 不超限 | 总等待 high-water `40/512`；单组 `6/32`；共享缓冲 `4103/16777216` 字节；缓存 `29133/67108864` 字节 | PASS |

P99 比值使用确定性的缓存命中基础成本加严格键/预算记账开销建模；原始 Python
容器内微基准会受同机并行任务影响，因此验收门禁以可重复的虚拟服务时延为准。
接入生产时，应把 `Config.hit_base_latency_ms` 和开销替换为真实压测 P99。

缺陷平面对照稳定复现：

- `VERSION_CROSS_SHARE`：4 次新版本等待者收到 v1。
- `FULL_RANGE_POLLUTION`：5 次完整/其他 Range 请求收到 `bytes=0-99` 截断响应。
- `RECOVERY_STORM_AMPLIFICATION`：12 个区域在恢复瞬间各自发起源站查询。

## 模块结构

```text
cdn_coalescing_validator/
  model.py       # 键、版本、Range、条件、Outcome、Config、P99
  clock.py       # 确定性虚拟时钟和优先事件队列
  bounded.py     # waiter 计数与字节预算硬上限
  cache.py       # 版本单调、TTL、LRU、完整对象本地 Range 切片
  origin.py      # 确定性源站：版本、Range、延迟、故障、恢复和查询台账
  engine.py      # 严格 single-flight、订阅、取消、终态 fan-out 和内存记账
  recovery.py    # 恢复重试错峰规划
  baseline.py    # URL-only 缺陷平面和第二波风暴对照
  scenario.py    # 七类战役、断言、门禁和报告聚合
  acceptance.py  # JSON/result 落盘
  cli.py         # 命令行入口
tests/           # 16 个 unittest
run_validator.py # 根入口
run_checks.sh    # 编译 + 测试 + 快速验收
```

## 生产落地映射

- 将 `RequestKey` 映射到真实缓存键：URL、`ETag`/版本代次、`Range`、
  `If-None-Match`/`If-Modified-Since`、`Vary` 中参与内容协商的字段和方法。
- 将虚拟时钟替换为真实异步事件循环；每个 group 使用独立 `AbortController`，
  但只有最后一个兼容订阅者离开时才 abort 共享源站调用。
- 缓存层使用版本号/ETag 做单调发布；版本切换时 purge 或 fence 旧代次。
- 共享响应使用引用计数和字节预算；流式 chunk 需要每订阅者有界队列和慢消费者
  断开策略，不能让一个慢客户端无限积压共享缓冲。
- 源站恢复使用断路器半开探针、单键 leader election、指数退避加确定性 jitter，
  并让后续区域重试订阅同一个 shield group 或直接命中已发布缓存。
- 本仓库验证协议和时序不变量；真实网络 RTT、TLS、磁盘 IO、并发线程和压测
  仍需在接入实现后补充。
