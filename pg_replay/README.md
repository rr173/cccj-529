# pg-pipeline-replay

在**没有 PostgreSQL 服务器、也没有 Psycopg 在线游标**的情况下，仅凭一段已完成
认证的 PostgreSQL 16 扩展查询流水线（extended-query pipeline）**双向协议消息
录制**，逐条重建每个查询的执行结果。

Psycopg 的流水线接口只能在会话进行中从游标读取结果或捕获异常；会话结束后手里
只剩协议字节时，它无法把录制还原成逐条结果。本工具就是这个离线还原器。

## 适用范围

* 单一 UTF-8 会话，认证已完成，从空会话状态开始。
* 客户端只发送普通查询流水线消息：`Parse`、`Bind`、门户 `Describe`、`Execute`、
  `Flush`、`Sync`。
* 每条查询依次为：可选 `Parse` → 一次 `Bind` → 可选门户 `Describe` →
  一次**无行数上限**的 `Execute`。
* 一个 `Sync` 前可有多条查询；下一组的请求可能在上一组应答到达前就已发出。
* 语句限于 `SELECT`、`INSERT`、`UPDATE`、`DELETE`。
* 可复用此前成功创建的命名语句，也可反复使用未命名语句与未命名门户。

## 运行

需要 Python 3.10+，仅用标准库。建议用隔离模式运行，避免当前目录的同名模块干扰：

```bash
# 文件输入
python3 -I pg_pipeline_replay.py recording.jsonl

# 标准输入
cat recording.jsonl | python3 -I pg_pipeline_replay.py

# 机器可读 JSON
python3 -I pg_pipeline_replay.py --json recording.jsonl
```

也可以作为库使用：

```python
from pg_replay import load_messages, replay, render_text

with open("recording.jsonl", encoding="utf-8") as fh:
    session = replay(load_messages(fh.read()))
print(render_text(session))
```

## 录制格式

支持 JSON Lines（每行一条消息）或单个 JSON 数组。每条消息给出方向与**完整协议
帧**（含 1 字节消息类型 + 4 字节长度 + 载荷），字节可用 hex 或 base64：

```json
{"direction": "client", "message": "5000000014..."}
{"dir": "S", "data": "<base64>"}
```

* 方向：`client`/`server`（也接受 `C`/`S`、`frontend`/`backend`、`fe`/`be`）。
* 数据字段名：`message`、`data`、`bytes`、`frame`、`payload`、`hex`、`b64`、
  `base64` 任一即可。
* 帧内声明的 4 字节长度必须与实际观测字节数一致，否则整条录制在载入时报错。
* 消息边界本身视为可信；工具只校验边界**之内**的内容。

## 重建语义

### 归属（SQL 模板反映服务器实际认定的语句）

* 语句槽（命名/未命名）只在观察到对应的 `ParseComplete` 时才更新。
* 因此，前一组失败而被服务器跳过的未命名 `Parse` **不会**覆盖此前已成功创建的
  未命名语句；下一组不带 `Parse` 的 `Bind` 仍绑定旧语句。
* 报告同时给出客户端请求的 SQL（`requested_sql`）与服务器实际认定的 SQL
  （`effective_sql`）；后者优先展示。

### 执行结果

* **成功**：给出服务器命令标签（`CommandComplete` tag）与收到的 `DataRow` 行数，
  以及结果描述的列数。
* **报错**：给出 `ErrorResponse` 中的 SQLSTATE，并把同一 `Sync` 组内随后被服务器
  跳过的查询标记为 `skipped`，记录触发跳过的错误消息序号。
* **Sync 自身报错**：归到对应组（`sync_error`），而不是错记到某个查询头上。
* **跳过**：服务器在错误恢复期间丢弃、直到该组 `Sync` 为止的查询。
* **未确定**：录制结束时仍缺乏足够证据判定的查询。

事务是否提交不在报告范围内；每条结果只描述该命令本身的执行情况。

### 损坏处理

* `DataRow` 出现截短、列长度越界，或列数与此前 `RowDescription` 不符时，记录消息
  序号与原因，并把该查询的录制结果标记为**损坏**；即使随后看到 `CommandComplete`
  也仍标损坏。
* 同一条消息之后的其它查询（含同组紧随其后的查询、出错前已发出的下一组）结果
  照常完整交付。
* 会话控制信息（消息次序、阶段、Sync 边界）损坏到无法确认归属时，明确给出
  `control_failures` 及无法判定的查询范围，并在重新对齐到下一个
  `ReadyForQuery` 后继续解码后续合法记录。

## 输出

文本报告按 `Sync` 组 → 组内位置列出每条查询；`--json` 输出结构化结果，字段包括
组号、组内位置、请求/实际 SQL、语句与门户名、状态、SQLSTATE、命令标签、数据行数、
损坏明细以及各阶段消息序号，便于后续自动化处理。

## 测试

```bash
python3 -I tests/test_replay.py
```
