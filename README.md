# 滚动替换下的全站累计请求计数演练

滚动更换服务实例时，Prometheus 仍需读到**全站累计完成的请求数**：不漏计、
不重计、总数不倒退。本项目用 FastAPI 实现一个可交互演练环境：两个本地
HTTP 实例 + 一个编排器 + （可选）Prometheus，支持 docker compose 启动。

## 场景与规则

每台实例只维护自己的 `instance_completed_requests_total`（counter，从 0 开始）。
编排器逐台执行滚动替换：

1. **drain**：待换实例停止接收新请求（新请求返回 503，LB 只转发给另一台）；
2. **等在途**：轮询实例的在途请求数，归零后才继续，慢响应会被如实等完；
3. **最终采样**：对旧实例做最后一次 `/metrics` 采样；
4. **折叠 + 换新（同一临界区）**：把旧实例的最终计数累加进该槽位的
   `carried`，再让实例 reset 成计数为 0、代号 +1 的“新实例”并恢复接单；
5. 最终采样**失败**时不换新：旧实例保持 draining 被保留，可重试；
   等待与重试期间另一台实例照常接单和采样。

## 正确性机制（为什么不会漏计 / 重计 / 倒退）

| 风险 | 机制 |
| --- | --- |
| 同一槽位并发采样、替换互相穿插 | 每槽位一把 `asyncio.Lock`，采样/替换/故障注入串行；锁是 per-slot 的，另一槽位不被阻塞 |
| 迟到的采样响应（替换后才返回）被错误计入 | 采样带实例代号 `generation`，与编排器期望代号不符一律拒绝，状态不变 |
| 同一代号重复/并发采样被重复累加 | 采样是**幂等刷新** `last_value`，不是加法；已折叠进 `carried` 的部分不会再加第二次 |
| 实例计数器异常倒退 | 同代号新值小于已采样值时拒绝该样本 |
| 换新瞬间总数掉零 | 折叠（`carried += 旧值`）、清零、reset、更新代号在持锁临界区内一次完成，外部观察不到中间态 |
| `/metrics` 读到撕裂值 | 端点在同步代码段内对各槽位取快照求和，不 await、不被协程切换打断 |

全站总数恒等式：

```
site_completed_requests_total
  = Σ_slot ( slot.carried + 当前代号的 last_value )
```

该值在所有测试与故障注入下单调不减。

## 启动方式

### docker compose（推荐演练方式）

```bash
docker compose up --build
```

- 演练页：<http://localhost:8000/>
- 编排器指标（Prometheus 抓取入口）：<http://localhost:8000/metrics>
- Prometheus：<http://localhost:9090/>（抓取 `coordinator:8000`）
- 实例 A/B 指标：容器内 8101 / 8102 端口的 `/metrics`

> 真实环境中“换新实例”是重建容器（计数器天然归零）；本演练在同一进程内
> 用 `POST /control/reset` 模拟等价语义：代号 +1、计数归零。

### 本地进程（无需 Docker）

```bash
pip install -r requirements.txt
./run_local.sh
```

## 演练页能做什么

- 批量发请求（轮询 / 随机），draining 实例自动跳过；
- **为两台实例分别设置并发上限**；调低上限时已接的请求继续执行，
  实例的实际在途数降到新上限以下后才会接新单；
- **满载分流**：首选实例明确 429 满载时立即改试另一台仍在接单的实例，
  两台都明确报满才记为“双机满载”；转发超时/连接中断记为“结果未知”并停止
  转发；页面逐条列出每条请求尝试过的实例与结果；
- 对任意实例**立即采样**，查看 carried / last_value / contribution 账本；
- 单步操作：drain、resume、retry；
- 一键整台替换（drain → 等在途 → 最终采样 → 换新）；
- 故障注入：慢响应（让替换进入在途等待）、采样失败（让最终采样失败、
  保留旧实例重试）、迟到采样（验证被代号校验拒绝）；
- 实时事件日志与全站总数展示。

## 并发上限与满载分流

实例侧（`/work`）的接单判定按顺序为：

1. `draining` → **503**（排空中，不是满载）；
2. `in_flight >= max_concurrency` → **429**（明确满载，未接单）；
3. 否则接单，`in_flight += 1`，处理完成后才计入本实例完成数。

判定与自增之间没有 await，是原子的；**调低上限不会打断在途请求**。

编排器转发单条请求的规则：

| 情形 | 行为 | 结果 |
| --- | --- | --- |
| 首选返回 200 | 停止 | `accepted` 已接单 |
| 首选返回 429 满载 | 立即试另一台仍在接单的实例 | 继续 |
| 两台都返回 429 | 停止 | `overloaded` 双机满载 |
| 首选超时 / 连接中断 | **停止，不重发** | `unknown` 结果未知 |
| 首选返回 503 / 其它明确错误 | 停止并如实返回 | `draining` / `failed` |

- 首选实例仍按原有规则选择（轮询 / 随机，只在 serving 的实例中选）；
- 每条结果都带 `attempts` 列表，逐条记录尝试过的实例、结果、耗时，
  首选那条标 `preferred: true`；
- `/metrics` 依旧按实例**实际完成数**采样累计，所以转发超时后实例端仍然
  跑完的请求，会在后续采样（含周期采样）时计入 `site_completed_requests_total`。

转发超时可通过 `POST /api/config/work-timeout {timeout}` 调整（默认 30 秒，
环境变量 `WORK_TIMEOUT`）；把它调得比实例慢响应更短即可复现“结果未知”。

## HTTP 接口摘要

编排器（端口 8000）：

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/metrics` | Prometheus 文本，含 `site_completed_requests_total` |
| GET | `/api/state` | 两槽位账本、并发上限/在途数与事件日志 |
| POST | `/api/requests` | 模拟 LB 发业务请求 `{count, mode}`，返回逐条 `attempts` |
| POST | `/api/config/work-timeout` | 设置业务转发超时 `{timeout}` |
| POST | `/api/slots/{a|b}/limit` | 设置实例并发上限 `{max_concurrency}` |
| POST | `/api/slots/{a|b}/sample` | 手动采样 |
| POST | `/api/slots/{a|b}/replace` | 整台替换；未完成返回 202，旧实例保留 |
| POST | `/api/slots/{a|b}/retry` | 最终采样失败后的重试 |
| POST | `/api/slots/{a|b}/drain` / `/resume` | 单步排空 / 恢复 |
| POST | `/api/slots/{a|b}/slow` | 注入慢响应 `{delay}` |
| POST | `/api/slots/{a|b}/fail-sample` | 开/关节点采样失败 `{enabled}` |
| POST | `/api/slots/{a|b}/debug/stale-sample` | 注入旧代号迟到采样，验证拒绝逻辑 |

实例（8101/8102）：`POST /work`（满载 429、排空 503）、`GET /metrics`、
`GET /state`、`POST /control/{drain,resume,reset,slow,fail-sample,limit}`、
`GET /health`。实例并发上限默认读 `INSTANCE_MAX_CONCURRENCY`（默认 100）。

## 测试

```bash
python3 -m pytest tests/ -q
```

- `tests/test_fold_logic.py`：折叠规则纯逻辑单测（幂等、代号拒绝、倒退拒绝、
  替换账本单调性）；
- `tests/test_rollover_e2e.py`：真实 uvicorn 三进程端到端测试，覆盖
  基础采样计数、完整替换折叠、慢响应排空、采样失败保留与重试、
  并发采样不重计、迟到采样拒绝、替换期间另一槽位流量不中断、
  Prometheus 文本格式；
- `tests/test_capacity_spillover.py`：并发上限与满载分流端到端测试，覆盖
  调低上限不打断在途、在途降到新上限以下才接新单、首选满载后分流、
  双机满载判定、转发超时记为结果未知且不重发、超时后实例端完成数仍计入
  `/metrics`、逐条尝试记录与原有首选规则。
