# Psycopg 同步连接池在线目标切换

本目录为 `psycopg_pool.ConnectionPool` 提供运行期切换 PostgreSQL 目标的能力，
并附带旧/新两个独立 PostgreSQL 实例、持续并发只读客户端、确定性
“占用连接 + 等待者”场景和容器编排。

## 1. 实现入口

核心代码在仓库的 Psycopg Pool 源码中：

- [`../psycopg_pool/psycopg_pool/pool.py`](../psycopg_pool/psycopg_pool/pool.py)
  - 新增 `ConnectionPool.switch_target(conninfo=None, *, kwargs=None)`；
  - 新增不可变结果对象 `TargetSwitch`；
  - 为每个连接记录 `_pool_target_generation`；
  - `_connect()` 在池锁内快照当前目标和 generation；
  - `_add_to_pool()` 拒绝旧 generation 连接，关闭后补建新目标连接；
  - `switch_target()` 在同一把池锁内完成目标指针和 generation 的线性化切换，
    并清空/关闭当前所有旧目标空闲连接。
- [`../psycopg_pool/psycopg_pool/base.py`](../psycopg_pool/psycopg_pool/base.py)
  - 初始化 `_target_generation = 0`。
- [`../psycopg_pool/psycopg_pool/__init__.py`](../psycopg_pool/psycopg_pool/__init__.py)
  - 导出 `TargetSwitch`。
- 文档：
  - [`../docs/advanced/pool.rst`](../docs/advanced/pool.rst) 的
    “Online target switching”；
  - [`../docs/api/pool.rst`](../docs/api/pool.rst) 的 `switch_target`；
  - [`../docs/news_pool.rst`](../docs/news_pool.rst) 发布说明。

用法：

```python
from psycopg_pool import ConnectionPool

with ConnectionPool(old_dsn, min_size=2, max_size=8, open=True) as pool:
    # 持续处理并发只读请求……
    confirmation = pool.switch_target(new_dsn)

    print(
        confirmation.generation,
        confirmation.evicted_connections,
        confirmation.waiting_clients,
    )

    with pool.connection() as conn:
        row = conn.execute(
            """
            SELECT COALESCE(NULLIF(current_setting('cluster_name', true), ''), 'unknown'),
                   (SELECT system_identifier FROM pg_control_system())
            """
        ).fetchone()
        print(row)  # 切换确认后的新请求只能看到 pg-new / 新 system_identifier
```

也可以只替换连接关键字：

```python
pool.switch_target(kwargs={"host": "pg-new", "port": 5432, "dbname": "switchlab"})
```

## 2. 正确性语义

`switch_target()` 返回时建立如下线性化点：

1. 新的 `conninfo` / `kwargs` 和新 generation 已在池锁内生效；之后创建的连接
   都属于新目标。
2. 切换瞬间仍在 `_pool` 中的旧目标空闲连接被移出并关闭，随后按槽位补建
   新目标连接。
3. 已被客户端取出、正在执行请求的旧连接不会被强关；这些“切换前已开始”的
   请求可以在旧实例上完成，返回时若发现 generation 已过期，池会关闭该旧连接
   并调度新目标连接。
4. 已在 `_waiting` 队列中的客户端不会被 `switch_target()` 失败。旧占用连接
   返回后不会把旧连接直接交给等待者；旧连接会被回收并触发新目标连接，等待者
   最终获得新实例连接。
5. `switch_target()` 返回后才开始的 `getconn()/connection()` 请求，不可能
   再拿到旧 generation 连接：旧空闲连接已清空，旧在途连接返回后会被 generation
   检查拦截。
6. `close()` 的既有语义保持不变：设置关闭标志、清空等待队列和空闲连接、
   停止 worker、关闭空闲连接，并用 `PoolClosed` 唤醒所有等待者；已取出的连接
   在 `putconn()` 时关闭回收。

调用方负责在切换前确认新实例可服务且业务数据已同步；池不做复制状态或目标
有效性校验。这与题目边界一致。

## 3. 测试与验收文件

| 文件 | 作用 |
| --- | --- |
| [`identity.py`](identity.py) | 查询并记录 `cluster_name`、`system_identifier`、服务器地址/端口、backend PID 和只读表行数 |
| [`acceptance_client.py`](acceptance_client.py) | 独立客户端验收程序：确定性 fence + 多线程持续只读负载；每条请求写 JSONL，输出汇总和 19 项断言 |
| [`test_target_switch.py`](test_target_switch.py) | pytest 集成测试（9 项）：空闲切换、kwargs 切换、占用+等待、并发负载、关闭唤醒/回收、切换后关闭竞态、关闭后切换、参数校验 |
| [`docker-compose.yml`](docker-compose.yml) | `pg-old`、`pg-new`、`switch-client` 三个独立容器，以及可选 `pytest` profile |
| [`Dockerfile.client`](Dockerfile.client) | 客户端/pytest 镜像，安装同步 Psycopg binary；运行时挂载本工作区修改后的 `psycopg_pool` |
| [`postgres-init/01_readonly_business.sql`](postgres-init/01_readonly_business.sql) | 两个实例启动时建立相同只读业务数据 |
| [`container_entrypoint.sh`](container_entrypoint.sh) | 容器内客户端入口，证据写入 `/evidence/run-<时间戳>` |
| [`run_local.sh`](run_local.sh) | 无 Docker 沙箱中的等价本地进程拓扑和一键验证脚本 |
| [`evidence/final-local-4/`](evidence/final-local-4/) | 最近一次完整本地实测证据（19 项验收检查 + 9 项 pytest） |
| [`evidence/local-all-1/`](evidence/local-all-1/) | 更高负载的一次完整运行证据（15,636 条请求） |

每条 JSONL 请求记录包含：

- `request_id`、`scenario`（`fence` / `load`）、线程名；
- UTC 时间和 `time.monotonic()` 时间戳；
- `ok`、`error_type`、`error`、延迟毫秒；
- `identity.instance_label`（`pg-old` / `pg-new`）；
- `identity.system_identifier`（两个独立实例不同）；
- 服务器地址、端口、`pg_backend_pid()`、只读表行数。

## 4. Docker Compose 运行方式

在有 Docker 的环境中：

```bash
cd /workspace/online_switch

# 构建客户端/pytest 镜像（两个服务共用同一个镜像）
docker compose build switch-client pytest

# 启动两个独立 PostgreSQL 容器；初始化 SQL 会在两个库中建立相同只读数据
docker compose up -d pg-old pg-new

# 运行持续并发客户端和确定性 fence；产物在 ./evidence/run-<时间戳>
docker compose run --rm switch-client

# 可选：在容器中运行 9 个 pytest 集成测试
docker compose --profile test run --rm pytest

# 清理
docker compose down
# 如要删除数据库数据卷：docker compose down -v
```

拓扑：

- `pg-old`：`postgres:15-alpine`，命令参数设置 `cluster_name=pg-old`，
  宿主机映射 `127.0.0.1:55452 -> 5432`；
- `pg-new`：`postgres:15-alpine`，`cluster_name=pg-new`，
  宿主机映射 `127.0.0.1:55453 -> 5432`；
- `switch-client`：Python 3.12 容器，安装 `psycopg[binary]` 和 pytest，
  将 `/workspace/psycopg_pool` 只读挂载到 `/app/psycopg_pool`，
  因而测试的是本次修改后的源码而不是 PyPI 旧版。

Compose 文件已用下载的 Docker Compose v2.29.7 执行 `docker-compose config -q`
校验通过。当前执行沙箱本身没有 `docker` CLI、Docker socket/daemon，且禁止
unprivileged user namespace，因此无法在该沙箱内实际启动容器；下面的本地
进程验证使用相同 PostgreSQL 15 二进制和完全相同的客户端代码路径。

## 5. 无 Docker 沙箱实测结果

当前沙箱中使用解压的 PostgreSQL 15.18 二进制初始化了两个独立数据目录，
分别以独立 OS 进程监听 `127.0.0.1:55442` 和 `55443`，配置不同
`cluster_name` 和不同 `system_identifier`：

- old：`pg-old`，system identifier `7717408761830953407`；
- new：`pg-new`，system identifier `7717408776069571020`。

使用安装在本地依赖目录中的 Psycopg 3.3.10 binary，以及
`PYTHONPATH=/workspace/psycopg_pool` 加载本修改后的池源码，运行：

```bash
OLD_PORT=55442 NEW_PORT=55443 \
PG_BIN=/home/node/lab/pg-root/usr/lib/postgresql/15/bin \
EVIDENCE_DIR=/workspace/online_switch/evidence/final-local-4 \
LOAD_THREADS=4 PRE_SWITCH=3 POST_SWITCH=6 FENCE_HOLD=0.25 \
./run_local.sh
```

结果（[`evidence/final-local-4/`](evidence/final-local-4/)）：

- 验收程序 **19/19 项检查通过**；
- pytest 套件 **9/9 通过**（含 kwargs-only 切换、切换后关闭竞态、关闭唤醒/回收等）；
  核心 fence/并发/关闭套件在开发中连续重复 5 次均全部通过；
- 确定性 fence 在切换前观测到：
  `pool_size=0, waiting=1, nconns=1, max_size=1, generation=0`；
- 占用连接的 occupant 成功且由 `pg-old` 服务；
- 等待中的 waiter 零失败，并在旧占用连接返回、旧 generation 连接被丢弃后
  由 `pg-new` 服务；
- 切换确认后启动的 post-switch 请求成功且由 `pg-new` 服务，其
  `started_monotonic >= switch.confirmed_monotonic`；
- 持续负载共 **6,245** 个 load 请求，加上 3 个 fence 请求，JSONL 共 6,248 行；
  **非预期失败 0**；
- 实例归属：`pg-old=2,090`、`pg-new=4,155`；
- 切换确认后开始的 **4,155** 个请求全部由 `pg-new` 处理，
  `post_confirmation_old=0`；
- 延迟：median `0.538 ms`，p95 `0.898 ms`，max `5.108 ms`，远低于验收阈值。

更早的高负载运行 [`evidence/local-all-1/`](evidence/local-all-1/) 使用
8 个 worker、切换前 4 秒/切换后 8 秒：

- **15,636/15,636 请求成功，错误 0**；
- old `5,143`、new `10,493`；
- 切换确认后 `10,493` 个请求全部为 new，old-after-confirmation 为 0；
- 延迟 p95 `2.176 ms`、max `12.99 ms`。

另外，针对上游既有同步池测试运行了一组相关回归
（`default_sizes`、大小校验、context、队列/等待、close/resize/check 等）：
**29 passed**；另有 2 个依赖 `pproxy` 代理的测试因沙箱未安装 `pproxy`
无法启动代理，与本次改动无关。

## 6. 复现实验命令

如果本机已有 PostgreSQL 15 服务端二进制：

```bash
cd /workspace/online_switch
PG_BIN=/usr/lib/postgresql/15/bin \
OLD_PORT=55452 NEW_PORT=55453 \
./run_local.sh
```

脚本会在 `$HOME/pool-switch-local/` 初始化两个独立集群，应用初始化 SQL，
运行验收客户端和 pytest，并把日志/证据写入
`evidence/local-<时间戳>/`。

只运行 pytest：

```bash
PYTHONPATH=/home/node/lab/pylibs:/workspace/psycopg_pool:/workspace/online_switch \
POOL_SWITCH_OLD_DSN='postgresql://postgres@127.0.0.1:55442/postgres' \
POOL_SWITCH_NEW_DSN='postgresql://postgres@127.0.0.1:55443/postgres' \
python3 -m pytest /workspace/online_switch/test_target_switch.py -q
```
