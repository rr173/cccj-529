# 部署与验收指南（docker-compose 拓扑）

本目录提供题目要求的完整运行拓扑与自动化验收脚本。组件本体在
[`../shipnotify/`](../shipnotify/README.md)，只依赖同步 Psycopg 3。

## 1. 拓扑（与题目一一对应）

```
                    ┌─────────────────────────────┐
                    │  pg-ship (PostgreSQL 15)    │  发货库
                    │  ship_shipment（发货单）     │
  shipper-east  ───▶│  ship_notify_outbox（发件箱）│◀─── shipper-west
  (EAST, ~5 tps)    │  recipient/route/switch_log │     (WEST, ~5 tps)
                    └──────────────┬──────────────┘
                                   │ 同步后台投递（DeliveryWorker / 容器 deliverer）
                    ┌──────────────┴───────────────┐
                    ▼                                ▼
        ┌────────────────────┐         ┌────────────────────────┐
        │ pg-recv-old (旧库)  │         │ pg-recv-new (新库)      │
        │ 初始：EAST 收件库    │         │ 初始：WEST；切换后 EAST │
        │ ship_notification_  │         │ ship_notification_     │
        │ inbox（幂等回执台账）│         │ inbox                  │
        └────────────────────┘         └────────────────────────┘
```

三个 PostgreSQL 实例 + 两个发货客户端分别运行在独立容器中；`deliverer`
是后台投递进程；`config-init` 一次性建表与路由；`acceptance` / `reconcile`
是按需运行的验收/核对容器。

端口映射到宿主机：发货库 `55431`、旧收件库 `55432`、新收件库 `55433`
（容器内均为 5432，账号 `postgres` / 密码 `postgres`，库名 `shipdb` /
`recvdb`）。

## 2. 一键自验（推荐，等价于题目的全部验收场景）

只启动三个数据库，然后在 `acceptance` profile 容器内运行验收驱动
（驱动会在该容器内再拉起 worker 与两个压测客户端子进程，避免与常驻 demo
服务重复）：

```bash
cd /workspace/deploy
docker compose up -d pg-ship pg-recv-old pg-recv-new
docker compose --profile acceptance run --rm acceptance
```

验收驱动 `deploy/run_acceptance.py` 依次执行并逐条断言（共 78 项检查）：

1. 建表/重置，配置 `EAST→EAST-OLD`、`WEST→RECV-NEW`；
2. **崩溃恢复**：注入“收件库提交后、写回执前 `os._exit(137)`”的 worker，
   验证旧库已有唯一首行、发货行停在 `in_flight`；重启健康 worker 后，
   同一 `receipt_id`/`accepted_at`/`recipient_id` 恢复，旧库仍只有一行，
   新库无此键；
3. **语义用例**：同号同内容重送（`created=False`、一行一回执）、同号不同
   内容抛 `NotificationConflictError` 且调用方事务仍可用、回滚后通知消失且
   通知号可被新内容合法复用、两站同号各自独立回执；
4. **并发压测 + 在线切换**：两个客户端各以 5 tx/s 持续提交（每个事务同时
   写 `ship_shipment` 与登记通知），运行约 8 秒后由驱动调用
   `perform_online_switch(EAST → RECV-NEW)`（切换在负载持续期间完成），
   再继续约 12 秒后优雅停止客户端；校验客户端零错误、事务延迟最大值
   < 5000 ms、实际速率约 5 tps，并逐份核对 manifest；
5. **三库核对**：`reconcile` 双向比对 outbox 与两个 inbox，输出
   `reconciliation-before-decommission.json`；按 manifest 统计 EAST 流量
   在旧/新库的归属（断言切换前后都有足量落库）、WEST 全部在新库；
6. **停用旧库演练**（仅本机脚本模式通过 `--decommission-old-cmd` 触发；
   compose 下见第 4 节手工步骤）：停旧库后新的东/西通知仍全部送达新库，
   发货库中旧时代回执仍可查询；恢复旧库后再次全量核对通过。

产物在宿主机 `deploy/runtime/acceptance-<时间戳>/`：每个客户端的 JSONL
manifest 与 latency 摘要、切换确认、崩溃恢复证据、两份对账报告、
`acceptance-result.json`。最新对账报告同时写到
`deploy/runtime/reconciliation-report.json`。

> 在没有 Docker 的开发沙箱中，同一驱动可用本机三个 PG 实例直接运行
> （子进程即“独立进程”，代码路径与容器完全一致）：
>
> ```bash
> python3 /workspace/deploy/run_acceptance.py \
>   --runtime-dir /home/node/lab/runtime \
>   --decommission-old-cmd 'bash /home/node/lab/stop_old.sh' \
>   --restore-old-cmd 'bash /home/node/lab/start_old.sh'
> ```

## 3. 常驻演示（三个 PG + 投递器 + 两个持续客户端）

```bash
cd /workspace/deploy
docker compose up -d --build
docker compose logs -f deliverer shipper-east shipper-west
```

客户端无限期以 5 tx/s 运行，manifest/摘要写入 `deploy/runtime/`。
停止：`docker compose down`（加 `-v` 同时删除数据卷）。

运行 pytest 组件测试（需要三个库；默认连本机 55431/2/3，compose 网络内
可传 `--ship-dsn` 等）：

```bash
PYTHONPATH=/workspace python3 -m pytest /workspace/shipnotify_tests -v
```

## 4. 在线切换东站并停用旧库（运维 Runbook）

负载持续运行时执行：

```bash
# 4.1 在线切流 + 排空钉在旧库的在途行 + 逐份核对旧库回执，产出停用确认
docker compose exec deliverer python -m shipnotify.cli switch \
  --shipping-dsn postgresql://postgres:postgres@pg-ship:5432/shipdb \
  --station EAST --to RECV-NEW --old EAST-OLD --drain-timeout 60
# 输出 JSON 中 "old_decommissionable": true 才允许继续。

# 4.2 全量对账并落报告（此时旧库仍在线，应 verdict OK / all_delivered=True）
docker compose --profile tools run --rm reconcile

# 4.3 确认无误后停用旧收件库
docker compose stop pg-recv-old

# 4.4 停用后验证东、西两站继续收件（在发货库登记并查询）
docker compose exec deliverer python -m shipnotify.cli register \
  --shipping-dsn postgresql://postgres:postgres@pg-ship:5432/shipdb \
  --station EAST --no 990001 --text '旧库停用后的东站通知'
docker compose exec deliverer python -m shipnotify.cli status \
  --shipping-dsn postgresql://postgres:postgres@pg-ship:5432/shipdb \
  --station EAST --no 990001
# status.receipt.recipient_id 应为 RECV-NEW、status=delivered。
# 旧时代通知（如切换前的通知号）仍可在发货库查到首次回执：
docker compose exec deliverer python -m shipnotify.cli status \
  --shipping-dsn postgresql://postgres:postgres@pg-ship:5432/shipdb \
  --station EAST --no <切换前通知号>
```

旧库容器/数据卷保留了切换前的全部 inbox 行；`deploy/runtime/` 中的对账
报告与 `switch-confirmation.json` 记录了每份通知的归属与首次受理结果。
如需重新启用旧库做审计查询：`docker compose start pg-recv-old` 后再跑一次
`reconcile`。

## 5. 崩溃恢复演练（可选）

```bash
# 用故障注入 worker 处理一条专用通知：收件提交后进程立即退出
docker compose run --rm deliverer python -m shipnotify.cli worker \
  --shipping-dsn postgresql://postgres:postgres@pg-ship:5432/shipdb \
  --fault crash_after_recipient_commit --worker-id crash-drill
# 此时直接查 pg-recv-old 的 ship_notification_inbox 可见该行，
# 而发货库 outbox 行停在 in_flight。
# 重启正常 deliverer（compose up -d deliverer 或再跑一个 worker）后，
# 同一通知以相同 receipt_id 恢复为 delivered，旧库不会出现第二行。
```

## 6. 本机沙箱实测结果（PostgreSQL 15.20，2026-12-09）

在无 Docker 的验证沙箱中，用解压的 PostgreSQL 15.20 在本机
55431/55432/55433 起三个独立实例（`system_identifier` 各不相同），以独立
OS 进程运行 worker 与两个负载客户端，连续两次完整运行验收驱动：

* **验收：78/78 检查通过（两次）**；pytest 套件 **13/13 通过**。
* 负载：东/西客户端实际速率 **5.049 / 5.049 tx/s**（目标 5），各提交
  101/102 笔（约 20 秒窗口），**非预期错误 0**。
* 登记事务（含写发货单 + 登记 + 提交）延迟：东站 p95 ≈ 1.4 ms、max ≈
  2.9 ms；西站 p95 ≈ 1.7 ms、max ≈ 5.0 ms —— 远低于 5 秒上限。
* 切换在负载持续期间完成，切流+排空+旧库核对耗时 **≈ 0.03 s**
  （worker 轮询 50 ms，在途行通常已排空；`drain_timeout` 兜底慢场景）。
* 归属核对（第二次运行，共 209 份通知全部 delivered）：
  `EAST-OLD` inbox 45 行全部 matched；`RECV-NEW` inbox 164 行全部
  matched；mismatches=0。东向压测键归属 `EAST-OLD=40 / RECV-NEW=61`
  （切换时刻前后），西向 102 份全部 `RECV-NEW`。
* 崩溃演练：故障 worker 退出码 137；恢复后 `receipt_id`、`accepted_at`、
  `recipient_id` 与崩溃前旧库首行完全一致，旧库每键仅 1 行。
* 旧库 `pg_ctl stop` 后新增 6 份东/西通知全部送达新库，发货库仍可查询
  旧时代回执；旧库重启后全量 reconcile 仍 OK。

证据文件见 `evidence/run4/`（结果 JSON、对账报告、切换确认、客户端摘要）。
