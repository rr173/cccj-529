# shipnotify — 发货通知事务性可靠投递组件（同步 / Psycopg 3）

本组件用 Psycopg 3 的**同步** API 实现“发货通知与发货单同生共死、已提交事务
可靠投递、撤销事务不通知客户、收件库在线切换、崩溃不产生重复回执”的完整语义。

它是一个只依赖 `psycopg` 的纯 Python 包，位于工作区根目录的 `shipnotify/`；
同时在 Psycopg 源码树内提供兼容入口 `psycopg/psycopg/shipnotify.py`，因此下面
两种导入方式都可用：

```python
from shipnotify import register_notification, DeliveryWorker, get_receipt
# 或在使用工作区 Psycopg 源码树时：
from psycopg.shipnotify import register_notification, DeliveryWorker, get_receipt
```

---

## 1. 核心模型

### 发货库（shipping database）

| 表 | 作用 |
| --- | --- |
| `ship_notify_outbox` | 通知发件箱。主键逻辑键为 `(station, notice_no)`（发货站 + 站内通知号），两个站可以使用相同通知号。行与调用方的发货事务在同一个 PostgreSQL 事务里写入。 |
| `ship_notify_recipient` | 收件库目录：`recipient_id`（首次受理的逻辑库标识，如 `EAST-OLD` / `RECV-NEW`）、DSN、物理实例 `system_identifier`。 |
| `ship_notify_route` | 站 → 收件库的当前路由，运维在线切换只更新这张表。 |
| `ship_notify_switch_log` | 切换与“旧库可停用确认”的审计记录。 |
| `ship_shipment` | 示例发货单表（由压测客户端创建；业务方可使用自己的发货单表）。 |

`ship_notify_outbox.status` 状态机：

```
queued ──claim(FOR UPDATE SKIP LOCKED)──▶ in_flight ──收件库幂等受理成功──▶ delivered
              ▲                                  │
              └──── 租约过期/启动恢复重领 ◀──────┘
                                                 └── 内容冲突等不可恢复错误 ──▶ failed
```

关键列：`attempts`、`lease_until`（认领租约/崩溃恢复）、
`target_recipient_id`（**认领时钉住的目标收件库**，切换后崩溃恢复仍投回原库）、
`receipt_recipient_id / receipt_id / receipt_content / receipt_accepted_at /
receipt_payload`（首次受理回执，只写一次）。

### 收件库（recipient database，每个收件实例一份）

```sql
CREATE TABLE ship_notification_inbox (
    receipt_id   UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    station      TEXT NOT NULL,
    notice_no    TEXT NOT NULL,
    content      TEXT NOT NULL,
    content_hash CHAR(64) NOT NULL,
    recipient_id TEXT NOT NULL,          -- 投递时携带的逻辑库标识
    instance_id  TEXT,                   -- pg_control_system().system_identifier
    origin_outbox_id BIGINT,
    accepted_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (station, notice_no)
);
```

唯一约束 `(station, notice_no)` 是“一份逻辑回执”的最终保障：重投时
`INSERT ... ON CONFLICT (station, notice_no) DO NOTHING` 后回读**首次**行，
`receipt_id` 与 `accepted_at` 永不改变。

---

## 2. 调用方：在自己的发货事务里登记通知

`register_notification(conn, station, notice_no, content)` 只执行一条幂等
`INSERT ... ON CONFLICT`，**绝不 commit/rollback**；事务由调用方决定提交或回滚。

```python
import psycopg
from shipnotify import register_notification

with psycopg.connect(SHIP_DSN) as conn:
    with conn.transaction():                 # 调用方自己的发货事务
        conn.execute(
            "INSERT INTO ship_shipment (station, shipment_no, payload) "
            "VALUES (%s, %s, %s)",
            ("EAST", "EAST-WB-000001", '{"order": 1}'),
        )
        reg = register_notification(
            conn,
            station="EAST",                  # 发货站
            notice_no=100001,                # 站内通知号；int 与 "100001" 等价
            content="您的包裹已出库发运，运单 EAST-WB-000001，请留意签收。",
        )
        # 业务方继续做自己的事；with 块正常结束才 COMMIT。
```

语义保证：

* **与发货单同生效**：通知行与发货单在同一事务；提交后后台才看得到，回滚则
  通知行一并消失，没有任何可投递的通知。
* **回滚不占号**：回滚后 `(station, notice_no)` 唯一键释放，以后合法登记可以
  立即使用同一通知号。
* **同站同号同内容 = 重送**：返回 `Registration(created=False)`，不新增行、
  不重置投递状态；最终只有一份逻辑回执。
* **同站同号不同内容 = 明确冲突**：抛出
  `shipnotify.NotificationConflictError`（带双方 hash 与原文）。该检查不产生
  SQL 错误，调用方事务仍然健康，可自行决定提交或回滚。
* **跨站同号互不影响**：唯一键含 `station`，东站与西站可以使用相同通知号。

通知号支持 `int` 或 `str`：整数与数字字符串归一化为同一键（`1` == `"1"`），
`"0001"` 这类字符串原样保留。

---

## 3. 后台投递进程（同步组件）

```python
from shipnotify import DeliveryWorker

worker = DeliveryWorker(
    shipping_dsn=SHIP_DSN,
    poll_interval=0.05,          # 空轮询间隔（秒）
    batch_size=100,
    lease_seconds=10.0,          # 认领租约；过期的 in_flight 可被任意 worker 重领
    route_refresh_interval=1.0,  # 路由表刷新间隔，在线切换秒级生效
    worker_id="deliverer-1",
)
worker.run_forever()             # 阻塞；SIGTERM/SIGINT 优雅停止
```

也可以在线程中运行并用 `threading.Event` 停止（测试即如此），或用 CLI：

```bash
python -m shipnotify.cli worker --shipping-dsn "$SHIP_DSN" \
    --worker-id deliverer-1 --poll 0.05 --refresh 0.2
```

投递协议（每条通知）：

1. 一个事务内 `SELECT ... FOR UPDATE SKIP LOCKED` 取一批到期行，再
   `UPDATE ... SET status='in_flight', attempts=attempts+1,
   lease_until=now()+lease, target_recipient_id=COALESCE(旧钉住值, 当前路由)`，
   提交认领。多 worker 并发安全。
2. 按 `target_recipient_id` 从目录解析收件库 DSN（缓存连接，失败重连）。
3. 在收件库执行幂等受理并**提交收件事务**，得到/回读首次 `Receipt`。
4. 在发货库把行更新为 `delivered` 并写入回执（一个事务）。

崩溃窗口分析：

* 若在第 3 步收件库提交后、第 4 步前进程退出：发货行停在 `in_flight` 且
  `target_recipient_id` 已钉住原收件库。重启时（启动恢复或租约过期）重领该行，
  仍投回**同一个**收件库；收件库唯一约束使重放回读首次行，回执
  `receipt_id/accepted_at/recipient_id` 完全不变，不会出现第二份回执。
* 组件内置故障注入 `fault="crash_after_recipient_commit"`（CLI
  `--fault crash_after_recipient_commit`，或环境变量 `SHIPNOTIFY_FAULT`），
  在收件提交后立即 `os._exit(137)`，供恢复演练与验收脚本使用。
* 投递遇到瞬时错误（连接失败等）按指数退避重试（`0.1s * 2^attempts`，上限
  30s 加抖动），行保持 `in_flight` 并刷新租约；内容冲突等不可恢复错误置
  `failed` 并记录 `last_error`，不会无限重试。

---

## 4. 查询投递状态与回执

```python
from shipnotify import get_delivery_status, get_receipt

st = get_delivery_status(ship_conn, station="EAST", notice_no=100001)
print(st.status)                 # queued / in_flight / delivered / failed
print(st.attempts, st.last_error, st.target_recipient_id)
print(st.receipt)                # Receipt | None

rcpt = get_receipt(ship_conn, "EAST", 100001)
print(rcpt.content)              # 原内容
print(rcpt.recipient_id)         # 首次受理的收件库标识，如 EAST-OLD
print(rcpt.instance_id)          # 收件实例物理 system_identifier
print(rcpt.receipt_id, rcpt.accepted_at)
```

CLI：

```bash
python -m shipnotify.cli status --shipping-dsn "$SHIP_DSN" \
    --station EAST --no 100001 --as-int
```

回执以发货库 outbox 为查询主存（收件库停用后仍可查询历史回执），收件库
`ship_notification_inbox` 是首次受理的权威台账；`reconcile` 做双向核对。

---

## 5. 在线切换东站收件库（旧库 → 新库）

初始路由：`EAST -> EAST-OLD`（旧库），`WEST -> RECV-NEW`（新库）。
切换是发货库内一次已提交的路由更新，**不触碰发货事务的 outbox 写入路径**，
因此两个发货客户端在切换期间可以继续并发提交。

编程方式（`SwitchManager` 流程封装在 `perform_online_switch`）：

```python
from shipnotify import perform_online_switch

confirmation = perform_online_switch(
    shipping_dsn=SHIP_DSN,
    station="EAST",
    new_recipient_id="RECV-NEW",
    old_recipient_id="EAST-OLD",   # 可省略，默认取当前路由
    drain_timeout=60.0,
)
print(confirmation.old_decommissionable)  # True 才允许停用旧库
print(confirmation.old_receipts_verified, confirmation.old_inbox_rows)
```

CLI：

```bash
python -m shipnotify.cli switch --shipping-dsn "$SHIP_DSN" \
    --station EAST --to RECV-NEW --old EAST-OLD --drain-timeout 60
```

流程保证：

1. 校验并连通新库、确保其表结构；写入 `switch_log(phase='cutover')`；
2. 提交路由更新（在线切流；worker 最迟 `route_refresh_interval` 后生效）；
3. 等待所有**钉在旧库**的未完成行（切换前已认领）投递完毕；
4. 连接旧库，逐份核对发货侧旧库回执与旧库 inbox（receipt_id、内容 hash、
   逻辑库标识），并检查旧库 inbox 无孤儿行；
5. 写入 `phase='confirmed'` 与确认报告，返回
   `SwitchConfirmation(old_decommissionable=True, ...)`。

切换后：新登记/未认领的东站通知走新库；切换前已受理的回执仍保存在发货库
回执列与旧库 inbox 中，查询 API 照常返回；切换前后提交的通知最终全部送达。
运维拿到确认后才可 `docker compose stop pg-recv-old`（或停旧实例）。

---

## 6. 拓扑初始化与核对

```bash
# 方式一：一条命令建好三个库的表、登记收件库与初始路由
python -m shipnotify.cli setup-topology \
  --shipping-dsn 'postgresql://postgres@pg-ship:5432/shipdb' \
  --recipient EAST-OLD='postgresql://postgres@pg-recv-old:5432/recvdb' \
  --recipient RECV-NEW='postgresql://postgres@pg-recv-new:5432/recvdb' \
  --route EAST=EAST-OLD --route WEST=RECV-NEW

# 方式二：分别执行 shipnotify/sql/01_shipping.sql 与 02_recipient.sql
python -m shipnotify.cli reconcile --shipping-dsn "$SHIP_DSN" \
    --json-out reconciliation-report.json --expect-ok
```

`reconcile` 连接发货库与目录中全部收件库，核对：每份 delivered outbox 的
回执在其声明的收件库中存在且 receipt_id/hash/标签一致；每个收件库 inbox 行
都有对应发货行；无 `failed` 行；路由无悬空引用。报告为 JSON，可作为
“每份通知归属与首次受理结果”的核对凭证。

---

## 7. 模块一览

| 模块 | 职责 |
| --- | --- |
| `shipnotify/outbox.py` | `register_notification`、状态/回执查询、键规范化与 hash |
| `shipnotify/worker.py` | `DeliveryWorker` 同步投递循环、认领协议、退避重试、故障注入、`accept_notification` 幂等受理 |
| `shipnotify/routing.py` | 收件目录、路由、`perform_online_switch` 切换与旧库核对 |
| `shipnotify/reconcile.py` | 三库双向核对与 JSON 报告 |
| `shipnotify/schema.py` / `sql/` | 幂等 DDL 与独立 SQL 脚本 |
| `shipnotify/model.py` | `Registration / Receipt / DeliveryStatus / Route / SwitchConfirmation` |
| `shipnotify/errors.py` | 冲突与配置异常体系 |
| `shipnotify/cli.py` / `__main__.py` | 运维 CLI |

测试：`shipnotify_tests/`（pytest，默认连接本机 55431/55432/55433 三个实例，
可用 `--ship-dsn/--old-dsn/--new-dsn` 或环境变量覆盖）。
端到端验收与容器拓扑见 `../deploy/README.md`。
