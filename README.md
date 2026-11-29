# PFC 看门狗队列演练与出口等待闭环诊断服务

机房调整交换机 PFC 看门狗前，用本服务做两类离散事件演练：

1. **单出口演练**（`POST /simulate`）：在同一出口的**两条优先级队列**上提交带时间戳的
   入队记录与 PFC 暂停记录，设定阻塞隔离阈值、恢复静默期和演练终点，观察哪些包会丢、
   什么时刻隔离、静默多久后恢复。
2. **多出口等待闭环诊断**（`POST /diagnose`）：几台交换机同时停发时，值班员判断是不是
   出口队列在互相等。提交各出口的入队和暂停日志、看门狗参数、共同的演练终点和告警时长
   （时间一律为**整数毫秒**）；报文可注明下一跳出口和队列，服务据此构建等待关系，
   找出连续存在满告警时长的等待闭环并返回首次告警时刻与环上节点。

## 一、模拟规则口径（/simulate 与 /diagnose 共用）

所有时间字段同单位（毫秒、微秒均可，按数值比较；`/diagnose` 限定整数毫秒），均为非负数。

1. **同刻处理顺序**：同一时刻先按输入顺序应用全部入队/暂停记录更新队列与暂停状态，
   再统一判定隔离或恢复，最后才处置报文。
2. **暂停覆盖**：新暂停记录覆盖该队列的剩余暂停时长（`pause_until = time + duration`）；
   `duration = 0` 立即解除暂停。
3. **隔离条件**：队列有包待发、且连续受暂停限制累计满 `threshold` 才隔离。
   - 连续计时从「暂停中且积压非空」开始；暂停解除或积压清空即清零；
   - 暂停自然到期时刻恰好等于阈值时刻时，按**先解停**处理（不隔离），积压立即发出。
4. **隔离处置**：隔离时刻丢弃全部积压（原因 `isolation_backlog`）；隔离期间到达的新包
   一律丢弃（原因 `isolated`）；另一级队列不受影响，照常转发。
5. **静默与恢复**：隔离时刻开始计静默（`silence_until = 隔离时刻 + silence`）；
   隔离期间每收到一条**正时长**暂停，静默重新起算；`duration=0` 只解停、不重算静默。
   暂停已结束**且**静默期满，队列才恢复。
6. **同刻撞车细则**（均遵循「先输入、后判定、再处置」）：
   - 恢复时刻与新包同刻：该包按隔离期间到达丢弃，随后队列恢复；
   - 解停（自然到期或 `duration=0`）与阈值同刻：解停优先，不隔离。
7. **终点处理**：处理到 `end` 当刻（含该刻的输入与判定）；晚于 `end` 的输入返回 422。
   终点仍被暂停的报文保留在 `pending` 中。
8. **长间隔不扫描**：纯事件驱动。每个队列的内部事件只有三个候选时刻——
   暂停到期、达到隔离阈值（`streak_start + threshold`）、静默期满；
   主循环每次直接跳到下一个输入时刻或下一个内部事件时刻，时间跨度再大也不逐毫秒推进
   （`tests/test_engine.py::test_long_interval_uses_event_jumps_not_millisecond_scan`
   用终点 `10^9`、稀疏事件验证）。
9. **同刻入队与暂停**：同一时刻既有报文入队、又有暂停记录时，批次结束后仍处于暂停的
   队列，其本刻入队的报文视为先被暂停拦下（本刻不发出、连续受限计时从本刻起算），
   保证暂停记录对同刻报文生效；同刻 `duration=0` 解停的队列不在此列，报文照常发出。

## 二、等待闭环诊断口径（/diagnose 专有）

1. **节点与边**：节点为「出口 + 队列」。报文可注明下一跳出口和队列（`next_hop_egress` /
   `next_hop_queue`，两者同时出现或同时缺省，且不能指向自身所在节点）。**只有因暂停仍
   待发、且注明下一跳的报文**才形成一条等待边（从所在节点指向下一跳节点）；未注明下一跳、
   已发出或已丢弃的报文不参与等待关系。同一出口队列的待发报文下一跳必须一致，冲突返回 422。
2. **先处置后核对**：每个事件时刻，各出口队列先按上面的看门狗规则处置完报文（发出/丢弃/
   保留待发），再重建等待图并枚举闭环；发出或丢弃的报文自然退出等待。
3. **闭环身份与连续计时**：每个节点出度至多为 1，沿边 DFS 枚举简单闭环；环按最小节点
   规范化（从最小节点起、按等待方向排列），同一闭环在不同时刻具有相同身份。闭环在某刻
   出现即从该刻起计时；任一时刻该闭环不成立（边消失、报文发出/丢弃、队列隔离清空等）
   即退出跟踪、计时清零；再次出现重新计时。**只要还有报文维持同一段等待关系（环身份
   不变），就接着计时**——换包但环不变不会重置。
4. **告警条件**：同一个闭环**连续存在满 `alert_duration`，且到点仍成立**，才触发首次
   告警；每个闭环只报首次。到点时刻被当作一个事件单独跳变，因此即使处在没有任何输入的
   长空档内，达到告警时长也会被记下。
5. **返回范围**：只返回演练终点 `end` 当刻及以前的首次告警；`alerts[].cycle` 按等待
   方向列出环上的出口和队列（末节点回到首节点）。未触发时 `triggered=false`、`alerts=[]`，
   并在 `message` 中说明（终点仍有环但未满时长 / 全程无满足条件的环）。`final_cycles` 与
   `final_waiting_edges` 给出终点当刻仍成立的闭环与等待边，便于值班员核对现场。
6. **整数毫秒**：`/diagnose` 全部时间字段（含 `threshold`、`silence`、`alert_duration`、
   `end`、各事件时刻与时长）必须为非负整数，浮点时间返回 422。

## 三、目录结构

```
app/
  models.py            # /simulate 的 Pydantic v2 模型与语义校验
  engine.py            # /simulate 离散事件演练引擎（无框架依赖，可单测）
  diagnosis_models.py  # /diagnose 的请求/响应模型（整数毫秒、下一跳校验）
  diagnosis_engine.py  # 多出口看门狗处置 + 等待图/闭环连续计时引擎
  main.py              # FastAPI 路由（/simulate、/diagnose、/health、/docs）
tests/                 # 引擎与 API 自测共 39 项
examples/sample_request.json      # /simulate 示例
examples/diagnose_request.json    # /diagnose 示例（三出口闭环）
Dockerfile
docker-compose.yml
requirements.txt
requirements-dev.txt  # 本地自测额外依赖（pytest、httpx），镜像运行不需要
```

## 四、启动方式

### Docker Compose（题目要求）

```bash
docker compose up --build
# 浏览器打开 http://localhost:8000/docs ，在 POST /diagnose 或 POST /simulate 上 Try it out
```

### 本地直接运行（本沙箱无 Docker 守护进程时采用）

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
uvicorn app.main:app --host 0.0.0.0 --port 8000
# 试跑诊断接口：
curl -X POST http://localhost:8000/diagnose \
  -H 'Content-Type: application/json' \
  --data @examples/diagnose_request.json
# 试跑原演练接口：
curl -X POST http://localhost:8000/simulate \
  -H 'Content-Type: application/json' \
  --data @examples/sample_request.json
```

## 五、请求与响应

### 5.1 POST /simulate（原接口，保持不变）

请求字段：`threshold`（>0）、`silence`（≥0）、`end`（>0）、`packets[]`、`pauses[]`。
报文对象：`id`（全局唯一）、`queue`（0/1）、`enqueue_time`；
暂停对象：`queue`、`time`、`duration`（0 表示解除）。

响应按队列给出 `sent` / `dropped`（原因 `isolation_backlog` / `isolated`）/
`pending` / `isolation_times` / `recovery_times`，顶层另汇总 `isolations`、
`recoveries` 事件流与 `summary` 计数。

### 5.2 POST /diagnose（新增）

请求字段：`threshold`、`silence`、`alert_duration`（均 >0，`silence` 可 =0）、
`end`（>0）、`packets[]`、`pauses[]`，时间全部整数毫秒。

- 报文对象：`id`（全局唯一）、`egress`、`queue`（≥0）、`enqueue_time`，
  可选 `next_hop_egress` + `next_hop_queue`；
- 暂停对象：`egress`、`queue`、`time`、`duration`（0 表示解除）。

响应字段：

- `triggered`：终点当刻及以前是否触发过告警；
- `alerts[]`：每个闭环的首次告警，含 `first_alert_time`、`formed_at`（本次连续存在
  的起始时刻）与按等待方向排列的 `cycle`（`egress` + `queue`）；
- `final_cycles` / `final_waiting_edges`：终点当刻仍成立的闭环与等待边；
- `message`：结论文字说明（未触发也说明原因）。

## 六、自测记录（实测）

环境：Python 3.11.2，FastAPI 0.165.0，uvicorn 0.55.0，pydantic 2.14.4，pytest 9.2.0，
httpx 0.28.1。

```
$ python -m pytest tests/ -q
39 passed in 0.79s
```

其中原 `/simulate` 引擎 13 项 + API 4 项全部保持通过；新增 `/diagnose` 引擎 16 项 +
API 6 项。诊断侧关键覆盖：

1. **闭环连续满时长才告警**（`test_cycle_alert_fires_when_continuous_for_alert_duration`）：
   三出口环 t=0 形成、告警时长 20，t=20 首次告警，环按等待方向 A→B→C 输出。
2. **未满时长断裂不告警**（`test_no_alert_when_cycle_breaks_before_duration`）：t=10
   解停一个出口，报文发出、边消失，环断裂，不告警且终点只剩悬空边。
3. **断裂重建重新计时**（`test_cycle_reforms_resets_timer`）：环 t=10 断裂、t=30 重建，
   首次告警按新形成时刻推迟到 t=50。
4. **长空档事件跳变**（`test_alert_inside_long_gap_via_event_jump`）：事件稀疏、终点
   `10^12` 也在 1ms 内完成，告警在无输入的空档内（t=5）照样记下，不逐毫秒扫描。
5. **看门狗隔离打破闭环**（`test_watchdog_isolation_breaks_cycle_and_drops_packets`）：
   隔离先于告警发生时，积压被丢弃、等待边消失，不告警。
6. 另有：无下一跳报文不成边、悬空边安全处理、自指下一跳 422、冲突下一跳 422、
   浮点时间 422、终点当刻到点仍告警、晚于终点到点不告警、同刻解停优先于隔离等。

本地 uvicorn 实测（与容器同启动链路）：`/health` 200、`/docs` 200、`/openapi.json`
含 `/simulate` 与 `/diagnose`、两个 POST 接口 200、非法请求 422。
`examples/diagnose_request.json` 实测在 t=20 对 A→B→C 闭环首次告警。

## 七、余项与限制

- 本沙箱未安装 Docker 守护进程，`Dockerfile` 与 `docker-compose.yml` 已按标准
  python:3.11-slim 镜像编写但**未在本机构建验证**；已用本地 uvicorn 实测等价启动链路
  （`/health`、`/openapi.json`、`/docs`、`POST /simulate`、`POST /diagnose` 均符合预期）。
- `/simulate` 仍固定同一出口两条队列（`queue` 仅接受 0/1）；`/diagnose` 的出口名为任意
  非空字符串、队列号为任意非负整数，节点数量不设上限。
- `/simulate` 时间支持浮点（比较带 `1e-9` 容差）；`/diagnose` 按题意限定整数毫秒。
- 未做报文长度/带宽建模，报文发出不占线速时间，即同刻可按 FIFO 批量发出。
