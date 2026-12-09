> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# Tidal Turbine Revert (`tidal_turbine_revert`)

面向双向贯流式潮汐电站涨潮（flood）与落潮（ebb）多潮位分段的水轮机出力特征归约、效率回归参数迭代与潮位标定表规则版本回滚隔离引擎。全栈仅依赖 Python 3.11 标准库运行，零第三方依赖。

## Quick Start (Local Pure Python 3.11)

Zero third-party dependencies — run directly with Python 3.11 standard library:

```bash
# 1. Run full sub-second unit test suite
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
PYTHONPATH=src pytest -q

# 2. Probe CLI pipelines and benchmarks directly
PYTHONPATH=src python3 -m tidal_turbine_revert.cli demo
PYTHONPATH=src python3 -m tidal_turbine_revert.cli bench --items 400
PYTHONPATH=src python3 -m tidal_turbine_revert.cli fault-replay

# 3. Start local stdlib HTTP API server
PYTHONPATH=src python3 -m tidal_turbine_revert.cli serve --host 0.0.0.0 --port 8000
```

## 核心能力

- **双向潮汐遥测接入与因果门限 (`sluice_head_feed`)**：解析上下游水位、桨叶角、导叶开度、机组转速与有功出力，按潮态分片并校验因果时间窗上界，阻断超前观测泄漏。
- **平潮停机掩码与无量纲缩放 (`slack_tide_mask`)**：识别平潮停机、导叶关闭、维护空槽与零权重哨兵记录，置零有效权重与特征向量，避免无效工况污染统计与梯度；对极端水头尺度进行指数解耦归一化。
- **跨潮位分片等价归约 (`runner_power_sum`)**：采用规范化键序排序与高精度十进制补偿累计，确保逐条、微批、全批、任意乱序及多潮位分片归并输出比特级一致。
- **涨落潮双相效率步进 (`ebb_flood_stepper`)**：按涨潮/落潮分别维护效率回归权重与偏置，支持基于缩放范数裁剪的梯度更新、周期衰减及规则版本校验。
- **空化漂移拦截与版本栅栏 (`cavitation_drift_gate`)**：识别水轮机空化突增与残差漂移异常机组，拦截失效或已回滚标定版本对应的陈旧累加状态。
- **SQLite WAL 标定台账与乐观锁回滚 (`tidal_wal_ledger`)**：基于 `PRAGMA journal_mode=WAL` 与 `BEGIN IMMEDIATE` 实现标定表版本管理、幂等分片提交、迟到分片撤回重算及跨模块版本回滚隔离。
- **撤回/补录重核修复与告警账本 (`reconciliation`)**：撤回迟到分片或补录旧数据后，按规范键重核有效记录（去重、排除撤回/隔离分片、因果截止），判定同潮段上下游受影响闭包并在 `shard/segment/phase/station` 间决定修复粒度；从干净基线确定性重建涨落潮效率权重与全量发电快照，同步把旧告警 `OPEN→CORRECTED`；跨版本补录按目标版本路由、旧版绝不写入当前版本，幂等键保证重跑不重复计入；修复报告留痕范围/粒度/摘要/告警/耗时/内存峰值与证据摘要，并守住 `config/defaults.json` 的时限与内存上限。
- **多相一致性与性能探针 (`head_revert_probe`)**：提供五态归约一致性校验、脏版本回滚隔离验证及线性复杂度压测探针。

## 快速启动

```bash
# 运行全部单元测试
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v

# 运行端到端潮位归约与回滚演示
PYTHONPATH=src python3 -m tidal_turbine_revert.cli demo

# 运行 O(N) 性能基准探针
PYTHONPATH=src python3 -m tidal_turbine_revert.cli bench --items 400

# 运行故障重放与版本回滚隔离验证
PYTHONPATH=src python3 -m tidal_turbine_revert.cli fault-replay

# 运行撤回/补录重核修复端到端叙事（26 项断言，退出码 0 表示全部通过；repair 为别名）
PYTHONPATH=src python3 -m tidal_turbine_revert.cli reconcile
PYTHONPATH=src python3 -m tidal_turbine_revert.cli repair --deadline-ms 5000 --max-peak-kib 262144

# 运行随机撤回/补录/重跑对抗 fuzz
PYTHONPATH=src python3 -m tidal_turbine_revert.cli fuzz --rounds 12 --seed 20261209

# 启动标准库 HTTP 诊断服务（容器内 8000，宿主机映射 18373）
PYTHONPATH=src python3 -m tidal_turbine_revert.cli serve --host 0.0.0.0 --port 8000
```

## HTTP 接口

- `GET /healthz`：服务健康检查与活跃标定版本状态
- `GET /routes`：导出全部已注册路由清单
- `POST /api/v1/tidal/ingest`：提交潮位分片遥测并触发归约与效率更新（支持 `idempotency_key` 与 `expected_lock_rev`）
- `POST /api/v1/tidal/retract`：撤回迟到或异常潮位分片，并重算对应版本检查点；撤回后自动执行重核修复，重建效率权重、发电快照并更正告警
- `POST /api/v1/tidal/rollback`：在乐观锁保护下将标定表回滚至历史安全版本并隔离旧版残余状态，回滚后自动全量重核
- `POST /api/v1/tidal/reconcile`（别名 `/api/v1/tidal/repair`）：重核有效记录，返回受影响范围、修复粒度计划、全量摘要/权重/快照、告警更正与资源度量证据（支持 `records`、`scope`、`granularity`、`idempotency_key`、`deadline_ms`、`max_peak_kib`）
- `POST /api/v1/tidal/backfill`：补录旧数据；`source_rule_version` 指向历史未栅栏版本时按该版本路由提交，栅栏/未知版本返回 422 并留告警证据
- `GET /api/v1/tidal/alerts`：查询告警账本（`status`/`rule_version`/`limit`）
- `GET /api/v1/tidal/reconciliations`：查询修复运行证据摘要
- `GET /api/v1/tidal/state`：查询当前潮位标定版本、锁修订号、双向效率参数摘要、最新发电快照与告警摘要

修复协议的完整契约（范围闭包规则、粒度决策、幂等与版本隔离、证据表、资源上限）见 [`docs/RECONCILIATION.md`](docs/RECONCILIATION.md)。

## Optional Docker Compose Deployment

Single `app` service container (no external databases or message brokers; maps host `18373` -> `8000`):

```bash
docker compose up -d --build
curl -fsS http://127.0.0.1:18373/healthz
docker compose down --remove-orphans -v
```
