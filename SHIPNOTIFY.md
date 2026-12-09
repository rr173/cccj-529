# 发货通知事务性可靠投递 — 交付说明

本目录在 Psycopg 3（同步 API）上实现了题目要求的整套组件与可执行验收环境。
详细设计见 [`shipnotify/README.md`](shipnotify/README.md)，部署/切换/验收手册见
[`deploy/README.md`](deploy/README.md)。

## 交付物

| 路径 | 内容 |
| --- | --- |
| [`shipnotify/`](shipnotify/) | **同步 Python 组件包**（仅依赖 `psycopg`）：事务内登记、后台投递 worker、收件库幂等受理与回执、路由/在线切换、三库对账、CLI、幂等 DDL 与 SQL 脚本 |
| [`psycopg/psycopg/shipnotify.py`](psycopg/psycopg/shipnotify.py) | `psycopg.shipnotify` 兼容入口（重导出 `shipnotify` 包），满足“在 Psycopg 中提供组件”的导入方式 |
| [`deploy/load_client.py`](deploy/load_client.py) | 两个持续写入发货客户端的容器入口：每笔事务同写发货单 `ship_shipment` 并登记通知，目标 5 tx/s，输出 manifest 与延迟/错误摘要 |
| [`deploy/run_acceptance.py`](deploy/run_acceptance.py) | 端到端验收驱动：崩溃恢复、幂等/冲突/回滚复用/跨站同号、双客户端负载、在线切换、停用旧库演练、三库对账（78 项断言） |
| [`deploy/docker-compose.yml`](deploy/docker-compose.yml) / [`Dockerfile`](deploy/Dockerfile) | 三个独立 PostgreSQL 实例 + config-init + deliverer + 两个 shipper 客户端 + acceptance/reconcile profile |
| [`shipnotify_tests/`](shipnotify_tests/) | pytest 套件（13 项：登记语义、投递/回执/崩溃子进程恢复、在线切换、多线程登记与双 worker 竞争） |
| [`deploy/evidence/run4/`](deploy/evidence/run4/) | 实测证据：验收结果 JSON、对账报告、切换确认、客户端延迟摘要、完整日志 |

## 调用方式（调用方保留事务控制权）

```python
import psycopg
from shipnotify import register_notification

with psycopg.connect(SHIP_DSN) as conn:
    with conn.transaction():                 # 调用方自己的发货事务（发货单 + 通知）
        conn.execute("INSERT INTO ship_shipment ...")
        register_notification(conn, station="EAST", notice_no=100001,
                               content="您的包裹已发运……")
    # 正常结束才提交；异常/显式 rollback 则发货单与通知一起回滚
```

后台投递：`python -m shipnotify.cli worker --shipping-dsn $SHIP_DSN`
查询回执：`python -m shipnotify.cli status --shipping-dsn $SHIP_DSN --station EAST --no 100001`
在线切换并取得旧库停用确认：
`python -m shipnotify.cli switch --shipping-dsn $SHIP_DSN --station EAST --to RECV-NEW --old EAST-OLD`
对账：`python -m shipnotify.cli reconcile --shipping-dsn $SHIP_DSN --json-out report.json`

## 关键正确性机制

* **事务性 outbox**：通知行与发货单同一事务写入发货库；提交才可见，回滚即消失，
  `(station, notice_no)` 唯一键随之释放，不会占住以后合法登记的通知号。
* **登记幂等与冲突**：`ON CONFLICT DO NOTHING` + 回读比对——同站同号同内容
  返回 `created=False` 的同一记录；同站同号不同内容抛
  `NotificationConflictError`，且不破坏调用方事务。站是唯一键的一部分，两站
  可共用通知号。
* **投递 exactly-once 逻辑回执**：worker 用 `FOR UPDATE SKIP LOCKED` 认领并把
  目标收件库**钉在 outbox 行上**；收件库 `UNIQUE(station, notice_no)` +
  `ON CONFLICT DO NOTHING` 后回读首次行。收件提交后进程崩溃时，恢复仍投回原
  库并取回同一 `receipt_id/accepted_at/recipient_id`，绝不产生第二份回执或
  改写首次受理结果（有 `crash_after_recipient_commit` 故障注入与自动验收）。
* **在线换库**：路由存于发货库表，worker 每 0.2–1s 刷新；切换 = 一次路由提交
  + 等待旧库钉住行排空 + 旧库回执逐份核对 + 写入 `confirmed` 确认。登记路径
  不读路由表，换库期间发货事务不受影响。
* **可核对归属**：回执保存原内容、首次受理逻辑库标识与物理实例
  `system_identifier`；`reconcile` 双向核对发货 outbox 与两个收件 inbox，
  输出 JSON 报告。旧库停用后，发货库中的回执仍可查询。

## 验证结果（本沙箱实测）

沙箱无 Docker，故用解压的 PostgreSQL 15.20 在本机 55431/55432/55433 起三个
独立实例（system_identifier 各异），以独立 OS 进程运行 worker 与两个客户端，
代码路径与容器一致：

* `deploy/run_acceptance.py` 连续运行（含最终脚本）**78/78 检查通过**；
  `shipnotify_tests` **13/13 通过**（多次重复稳定）。
* 两客户端各 **5.049 tx/s**、各提交约 101/102 笔、**非预期错误 0**；
  登记事务延迟 p95 ≈ 1.4–1.7 ms、max ≈ 2.9–5.0 ms（要求 < 5000 ms）。
* 切换在负载持续期间完成，切流+排空+旧库核对 ≈ 0.03 s；209 份通知全部
  delivered，旧库 45 行、新库 164 行回执全部 matched，mismatches=0；
  东向压测归属旧库 40 / 新库 61，西向 102 份全在新库。
* 崩溃演练退出码 137，恢复后回执标识与崩溃前首行完全一致、每键仅一行；
  旧库停止后新增东/西通知全部送达新库，旧时代回执仍可查，旧库恢复后对账 OK。

容器化复现：

```bash
cd deploy
# 全自动功能/崩溃/负载/切换/对账验收（驱动在 acceptance 容器内自建 worker 与客户端）
docker compose up -d pg-ship pg-recv-old pg-recv-new
docker compose --profile acceptance run --rm acceptance
# 常驻拓扑（3 PG + deliverer + 两个无限压测客户端）
docker compose up -d --build
# 负载进行中在线切换东站并取得旧库停用确认，然后停旧库做停用后验证（见 deploy/README.md 第 4 节）
docker compose exec deliverer python -m shipnotify.cli switch \
  --shipping-dsn postgresql://postgres:postgres@pg-ship:5432/shipdb \
  --station EAST --to RECV-NEW --old EAST-OLD
docker compose --profile tools run --rm reconcile
docker compose stop pg-recv-old
```

> 本机沙箱无 Docker，上述同一驱动已用三个独立 PostgreSQL 15 实例 + 独立 OS
> 进程完整跑通（含旧库实际 stop/start 钩子），证据见
> [`deploy/evidence/run5/`](deploy/evidence/run5/)。
