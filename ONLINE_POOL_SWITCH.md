# Psycopg 同步连接池在线目标切换 — 交付说明

本次为 `psycopg_pool.ConnectionPool` 增加了运行期在线切换 PostgreSQL 目标的
能力，并提供独立容器拓扑、持续并发客户端和可核对证据。详细说明见
[`online_switch/README.md`](online_switch/README.md)。

## 代码变更

- `psycopg_pool/psycopg_pool/pool.py`
  - 新增 `ConnectionPool.switch_target(conninfo=None, *, kwargs=None) -> TargetSwitch`；
  - 新增 `TargetSwitch` 结果对象和 `target_generation` 属性；
  - 用 target generation 防止切换前已创建的旧实例连接在切换后被复用；
  - 切换时原子更新目标并清空/关闭旧目标空闲连接；
  - 旧的已取出连接可完成当前请求，返回时被回收并由新目标连接替代；
  - 等待队列不失败，由新目标 replacement 连接继续服务。
- `psycopg_pool/psycopg_pool/base.py`：初始化 `_target_generation`。
- `psycopg_pool/psycopg_pool/__init__.py`：导出 `TargetSwitch`。
- `docs/advanced/pool.rst`、`docs/api/pool.rst`、`docs/news_pool.rst`：文档与发布说明。

## 测试与容器

- `online_switch/docker-compose.yml`：`pg-old`、`pg-new`、`switch-client`
  三个独立容器，另有 `pytest` profile。
- `online_switch/acceptance_client.py`：并发只读客户端，逐条记录结果和实际
  服务实例（`cluster_name` + `system_identifier` + backend PID 等）。
- `online_switch/test_target_switch.py`：9 个 pytest 用例，明确覆盖
  “切换时一个请求占用唯一连接、另一个请求正在等待”的场景，以及关闭唤醒/回收、
  切换后关闭竞态和 kwargs 切换。
- `online_switch/run_local.sh`：无 Docker 沙箱中的等价独立 PG 进程验证脚本。

## 实测结果

当前沙箱无 Docker daemon/socket 且禁止 user namespace，因此使用两个独立
PostgreSQL 15.18 进程（不同端口、`cluster_name`、`system_identifier`）运行了
同一客户端和测试代码：

- 端到端验收 19/19 通过；pytest 9/9 通过；
- 最近一次完整运行 `online_switch/evidence/final-local-4/`：
  6,248 条 JSONL 请求记录，负载请求 6,245 条全部成功，非预期失败 0；
- 切换确认后开始的 4,155 个负载请求全部由 `pg-new` 处理，旧实例为 0；
- fence 场景切换前状态为 `pool_size=0, waiting=1`；占用者由旧实例完成，
  等待者和切换后请求均由新实例成功服务；
- 高负载补充运行 `online_switch/evidence/local-all-1/`：15,636 个请求零失败，
  切换后 10,493 个请求全部落到新实例。

容器复现：

```bash
cd /workspace/online_switch
docker compose build switch-client pytest
docker compose up -d pg-old pg-new
docker compose run --rm switch-client
docker compose --profile test run --rm pytest
```
