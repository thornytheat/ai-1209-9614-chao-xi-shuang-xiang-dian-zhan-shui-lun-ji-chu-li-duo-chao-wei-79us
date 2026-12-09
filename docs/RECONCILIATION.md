# 撤回 / 补录后的重核修复协议 (`reconciliation`)

本模块解决一类数据生命周期问题：电站撤回迟到分片、补录旧数据、跨版本补录、标定表切换或回滚之后，
**效率回归权重、发电快照与告警账本仍停留在变更前结论**。`reconciliation` 子包把“重核有效记录 →
判定受影响范围 → 决定修复粒度 → 全量重建出力/权重/快照 → 同步更正告警 → 原子留据 → 资源守限”
固化为一条幂等、可重放、可审计的流水线。

## 1. 触发场景与入口

| 触发 | 入口 | 行为 |
|---|---|---|
| 撤回迟到/异常分片 | `TidalStationCoordinator.retract_shard(...)` | WAL 标记 `RETRACTED` 后**自动**执行一次 `trigger_type="retraction"` 的段闭包修复 |
| 补录当前版本旧数据 | `coordinator.backfill_records(..., source_rule_version=None|当前版本)` | 幂等摄入后可再调用 `reconcile(...)` 做全量重核 |
| 跨版本补录旧版数据 | `backfill_records(..., source_rule_version="tide-vX")` | 用**目标版本规则**归约并写入目标版本自己的提交链；当前活跃版本指针与修订号不变 |
| 版本切换 / 回滚 | `coordinator.rollback_version(...)` | 回滚后自动执行 `scope="station"` 全量重建，并更正被栅栏版本的告警 |
| 人工调度重核 | `coordinator.reconcile(...)` / `POST /api/v1/tidal/reconcile` | 支持传入权威有效记录集与 `idempotency_key` |
| 对抗验证 | `python -m tidal_turbine_revert.cli fuzz --rounds N` | 随机撤回/补录/重跑，校验幂等、确定性与资源上限 |
| 端到端演示 | `python -m tidal_turbine_revert.cli reconcile`（别名 `repair`） | 26 项断言的完整叙事，退出码反映是否全部通过 |

HTTP 路由：

- `POST /api/v1/tidal/reconcile`（`/api/v1/tidal/repair` 为别名）
- `POST /api/v1/tidal/backfill`
- `GET  /api/v1/tidal/alerts?status=OPEN&rule_version=...&limit=...`
- `GET  /api/v1/tidal/reconciliations?limit=...`

## 2. 有效记录重核与防重复计入

1. 输入记录经 `ingest_telemetry_batch` 做结构校验与因果截止隔离；畸形行计入 `malformed_rejected`，
   超前观测计入 `future_quarantined`，均不参与计算。
2. 按规范键 `(unit_id, ts_ms, record_seq, shard_id)` 去重：
   - 完全相同的重复提交只计一次（`duplicate_records_skipped`），重跑不会重复计入；
   - 同键但载荷不同视为数据冲突，抛出 `ReconciliationError`，拒绝静默合并。
3. 属于 `RETRACTED` / `QUARANTINED` 提交或栅栏分片的记录被排除（`excluded_invalid_shard`）。
4. 修复采用**从干净基线的确定性全量重建**，而不是在旧权重上做增量加减：
   - 有权威记录集时： cavitation 衰减 → 按涨/落潮掩码缩放 → 高精度归约 → 规范顺序步进；
   - 仅台账可用时（撤回自动修复的默认路径）：重放 `shard_phase_reductions` 中按
     `commit_id ASC, ebb→flood` 排序的方向性分段摘要，精确复现存活分片的权重链。
5. 同一 `idempotency_key` 的修复运行在事务内查重：返回首次报告且 `deduplicated=true`，
   不再插入检查点/快照/运行记录。提交层的 `idempotency_key + payload_digest` 提供第二道幂等防线。

## 3. 受影响范围判定与修复粒度

调度时限要求尽量缩小范围，但只修单个分片会让同一潮段内上下游水位/机组的统计与权重偏离。
`scope.build_affected_scope` 用并查集把分片节点连成闭包，边均带可审计原因：

- `label_family`：共享“相位 + 段族”标签（如 `ebb-s1`、`ebb-s2` 归一化后同属 `ebb-s` 族）；
  当双方都有时间边界时，仅当时间间隔不超过 `tide_segment_gap_ms`（默认 120000ms）才连边，
  避免把相隔多个潮周期的同名序号误并。
- `time_contiguity`：同相位、时间区间相邻（gap ≤ 段间隔）的连续潮运行。
- `commit_mapping`：外层提交分片与其折叠的记录级分片标签。
- `explicit_closure`：调用方显式指定的关联边。

粒度层级为 `shard < segment < phase < station`。`plan_repair_granularity` 的决策规则：

- `auto`：撤回类触发默认选 **`segment`**（包含整个同潮段闭包的最窄安全粒度）；
  若种子分片被判定为段隔离才允许 `shard`；`manual_reconcile` / `version_rollback` /
  `version_switch` 选 `station` 全量。
- 显式请求 `shard` 但闭包 `segment_coupled=true` 时，**系统拒绝过窄粒度并升级到 `segment`**，
  `selection_reason` 记录原因。
- 成本模型 `est_ms = cost_per_shard_ms*shards + cost_per_record_ms*records`、
  `est_peak_kib = peak_base_kib + peak_per_record_kib*records` 对四个候选粒度分别给出
  `fits_deadline` / `fits_memory`，随报告留据。

报告 `scope` 中包含 `segment_keys`、`shard_ids`、节点时间窗/机组、边与闭包原因；
`plan` 中包含候选方案与最终选择理由。修复执行始终以存活有效集重建**权威全量结果**，
范围决定深度复核、告警更正信封与证据边界。

## 4. 版本隔离

- 活跃版本的归约/权重/快照只写 `ledger_meta.active_rule_version` 指向的版本；
  `commit_shard_and_checkpoint` 与修复事务均校验版本一致且规则未被栅栏。
- 跨版本补录声明 `source_rule_version`：
  - 目标为已知、未栅栏的历史版本：用该版本持久化的 `TideTableRule` 参数重新掩码归约，
    经 `commit_backfill_shard` 写入该版本的 `shard_commits` / `shard_phase_reductions` /
    检查点 / 审计（`BACKFILL_COMMIT`），**不更新活跃修订号**；随后 `commit_version_rebuild`
    重建该旧版本自己的权威快照与权重。活跃 v2/v3 的模型与快照不受影响。
  - 目标版本已栅栏或不存在：写入被拒绝（`StaleVersionRejectedError` → HTTP 422），
    同时写入 `backfill_version_mismatch` 告警与 `BACKFILL_BLOCKED` 审计证据。
- 回滚把被取代版本置 `is_fenced=1`、其检查点 `is_quarantined=1`、提交分片 `QUARANTINED`；
  回滚后的全量修复只重放目标版本的 `COMMITTED` 方向性归约，并把栅栏版本的遗留 OPEN 告警
  更正为 `CORRECTED`。

## 5. 告警账本同步更正

`alert_records` 以确定性 `alert_key = sha256(alert_type|rule_version|phase|sorted(shards)|sorted(units))[:16]`
为主键：

- 摄入时漂移评估（空化超限、水头方差漂移、残差漂移、版本栅栏）即 upsert OPEN 告警；
  同一结论重跑刷新结论与 `last_seen_rev`，不产生重复行。
- 修复重算后：仍成立的结论按同键刷新（reconfirmed）；其来源分片已撤回、或落在修复闭包内
  且结论已随有效集重核消失的 OPEN 告警，在修复事务内 `OPEN -> CORRECTED`，记录
  `resolved_rev`、`reconciliation_id` 与更正原因；栅栏版本告警随回滚更正。
- `GET /api/v1/tidal/alerts` 可按状态/版本查询；`/api/v1/tidal/state` 附带 `open` 告警摘要。

## 6. 快照、检查点与证据

新增四张表（均在同一 SQLite WAL 库、同一 `BEGIN IMMEDIATE` 事务内提交修复结果）：

- `shard_phase_reductions`：每个提交的涨/落潮方向性累加器与摘要 + 时间/空化元数据；
- `alert_records`：告警账本；
- `generation_snapshots`：每次修复的全量发电快照（合并摘要、分相摘要、出力总量、记录/分片数、
  证据摘要）；
- `reconciliation_runs`：修复运行（触发、范围、计划、完整报告 JSON、幂等键）。

`reconciliation_runs.report_json` 与返回体即证据包：触发信息、范围图、粒度计划、限额、
计数、实测 `elapsed_ms` / `peak_kib`（`tracemalloc`）、修复前后模型与快照、全量摘要、
分相摘要、步进轨迹、告警增改清单、证据项列表与 `evidence_digest`（对摘要+权重+范围+计数+
告警键的规范 JSON SHA-256）。审计流额外写入 `RECONCILE_REPAIR` / `VERSION_REBUILD` /
`BACKFILL_COMMIT` / `BACKFILL_BLOCKED` / `ALERT_RAISED` 事件。

## 7. 资源上限（现网护栏）

默认限额来自 `config/defaults.json`，可被 CLI 参数或 API 字段覆盖：

- `repair_deadline_ms = 5000.0`
- `repair_max_peak_kib = 262144`（256 MiB）
- `tide_segment_gap_ms = 120000`

报告输出 `within_time_limit` / `within_memory_limit` / `within_limits`；
`enforce_limits=true` 时超限抛出 `RepairLimitExceeded`。实现为纯标准库 O(N) 单遍归约、
十进制高精度累加，不复制全量数据结构。实测（本机）：5000 条记录全量重核约 0.42s、
追踪峰值约 2.7 MiB；2000 条记录撤回+台账重放修复约 6–9ms、峰值 < 60 KiB；
12 轮随机 fuzz（36 次修复）最大约 8.6ms / 55 KiB，全部远低于上限。
