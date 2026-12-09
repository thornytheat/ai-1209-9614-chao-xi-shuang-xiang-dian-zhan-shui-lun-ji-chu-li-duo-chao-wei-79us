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

# 启动标准库 HTTP 诊断服务（容器内 8000，宿主机映射 18373）
PYTHONPATH=src python3 -m tidal_turbine_revert.cli serve --host 0.0.0.0 --port 8000
```

## HTTP 接口

- `GET /healthz`：服务健康检查与活跃标定版本状态
- `GET /routes`：导出全部已注册路由清单
- `POST /api/v1/tidal/ingest`：提交潮位分片遥测并触发归约与效率更新（支持 `idempotency_key` 与 `expected_lock_rev`）
- `POST /api/v1/tidal/retract`：撤回迟到或异常潮位分片并重算对应版本检查点
- `POST /api/v1/tidal/rollback`：在乐观锁保护下将标定表回滚至历史安全版本并隔离旧版残余状态
- `GET /api/v1/tidal/state`：查询当前潮位标定版本、锁修订号与双向效率参数摘要

## Optional Docker Compose Deployment

Single `app` service container (no external databases or message brokers; maps host `18373` -> `8000`):

```bash
docker compose up -d --build
curl -fsS http://127.0.0.1:18373/healthz
docker compose down --remove-orphans -v
```
