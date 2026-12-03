# CI Job Finalizer — FastAPI Linux CI 作业收尾服务

构建脚本（主进程）退出后，编译子进程有时仍在运行、仍持有输出管道。本服务用
FastAPI 把“一次 CI 构建样例”包成一个**独立进程组的作业**，持续收取 stdout/stderr，
按作业号提供状态与日志查询，并严格实现收尾判定、**按号暂停/继续（暂停段只扣一次
运行时限）**、超时杀组和受预算约束的日志保留。

## 1. 核心语义

- **两路持续收集**：每个作业启动两个 reader 线程，分别 `os.read` 管道直到 EOF，
  输出实时写入有界滚动缓冲，子进程再多输出也不会撑爆管道缓冲区。
- **作业结束的充要条件（同时满足）**：
  1. 同进程组（`start_new_session=True`，pgid = 组长 pid）中**没有存活进程**
     （通过扫描 `/proc/*/stat` 的 `pgrp` 判定，僵尸进程 `Z` 不计入存活）；
  2. stdout、stderr **两路管道都收到 EOF（收尽）**。

  因此：主脚本先退出、子进程继续写日志时，作业会一直等到子进程结束且管道 EOF；
  子进程关掉管道写端（重定向到 `/dev/null`）但继续运行时，即使两路已 EOF，
  只要组内还有活进程，作业仍保持 `running`。
- **按号暂停 / 继续（`POST /jobs/{id}/pause`、`/resume`）**：
  - 暂停以 `killpg(pgid, SIGSTOP)` 冻结**整个作业进程组**（组长与所有后代），
    继续时 `SIGCONT` 唤醒原进程，**原进程与原管道不变**，构建从停下处接着跑。
  - 查询快照中的 `pause_status` 有三态：`active`（未暂停、计时中）、
    `pausing`（已发 SIGSTOP，正在轮询确认组内每个非僵尸成员都进入停止态
    `T/t`）、`paused`（已确认全停，运行时限时钟冻结）；并提供
    `remaining_time_seconds`（剩余运行时限，暂停期间保持不变）、
    `pause_count`、`paused_seconds` 与 `pause_segments`（每段的确认时刻、
    恢复/收尾时刻、时长与结束原因 `resume|cancel|timeout|completed`）。
  - **计时只在“确认停齐”后冻结**：发 SIGSTOP 到首次扫描确认之间的 `pausing`
    窗口仍计入运行用时（轮询间隔 0.1s）。哪怕主脚本已先退出，只要组内幸存
    子进程尚未被观测到 `T`，时钟就不停。
  - **到时限时若暂停尚未确认停齐且组内仍有活进程，照常超时**：超时路径先
    `SIGCONT` 唤醒（否则停止态进程收不到 SIGTERM）再发 SIGTERM/SIGKILL，
    终态仍为 `timeout`。
  - 继续时关闭当前确认段并把该段时长**只扣一次**到运行用时（ deadline 相应
    后移），随后按剩余时限计时；多次暂停逐段累加。所有状态迁移只在唯一的
    supervisor 线程发生，API 仅置请求标志，因此**并发或重发 pause/resume
    幂等**：重复请求返回 `duplicate=true`，绝不会产生重复扣段。
  - 一旦取消或超时收尾开始（`cancel_requested`/`stop_reason` 已置位）或作业
    已终态，新的 pause/resume 请求一律 **HTTP 409**。
  - **已暂停的作业也可以取消**：cancel 走同一条杀组+收管路径（先 CONT 再
    TERM，2s 宽限后 KILL），确认中的暂停段按 `ended_by=cancel` 记一次，
    两路输出照常收齐，终态 `cancelled`。
- **时限与超时**：调用方设置 `time_limit_seconds`（按“运行用时”计，扣除已确认
  暂停段）。到达时限时若组内仍有存活进程，立即记录超时决策（`timed_out=true`、
  `stop_reason="timeout"`，状态在清理完成前仍为 `running`），向整个进程组发
  `SIGTERM`，2 秒宽限后仍存活则 `SIGKILL`；随后回收组长、 join reader，收齐
  管道残余输出，最终状态才落为 `timeout`。手动
  `POST /jobs/{id}/cancel` 走同一条清理路径，终态为 `cancelled`。
- **日志预算策略**（`app/retention.py`，纯函数）：
  - 调用方必须给 `log_budget_bytes >= 2048`（API 强校验，否则 422）；
  - 每流至少保留最后 `min(1024, 总字节)` 字节——不足 1 KiB 全留；
  - 先满足两条 1 KiB 保底，剩余预算按各流“保底之后的积压量”比例分配
    （Hamilton 最大余数法，确定性），保证 `保留总量 <= 预算`；
  - 每流分别返回 `truncated`（保留长度 < 实际总字节）与 `retained_bytes`，
    raw 文本端点另带 `X-Log-Truncated / X-Log-Total-Bytes / X-Log-Kept-Bytes` 头。

## 2. 快速开始（Docker Compose，推荐）

```bash
# 构建并后台启动 API（demo 服务在 profile 里，不会随默认 up 启动）
docker compose up --build -d api
docker compose ps
curl - http://localhost:8000/healthz        # {"status":"ok"}
# 交互式文档： http://localhost:8000/docs

# 方式 A：在 compose 网络里运行内置 API 示例 + 自测容器（一次性，退出码即结果）
docker compose --profile demo up --build -d demo
docker compose logs -f demo                # 看到 SELF-CHECK SUMMARY: 96 passed, 0 failed

# 方式 A2：运行聚焦的暂停/继续演示（含暂停后续跑、暂停后取消、继续后按剩余时限超时）
docker compose --profile demo up --build pause-demo
docker compose logs pause-demo             # 看到 PAUSE DEMO SUMMARY: 45 passed, 0 failed

# 方式 B：在宿主机上对已发布的 8000 端口运行零依赖示例/自测
API_BASE=http://localhost:8000 python3 examples/api_demo.py
API_BASE=http://localhost:8000 python3 examples/pause_demo.py   # 暂停专项，45 项断言

# 方式 C：纯 curl 分步演示
API_BASE=http://localhost:8000 bash examples/curl_demo.sh
API_BASE=http://localhost:8000 bash examples/pause_demo.sh      # 暂停后续跑 + 暂停后取消

# 宿主机一键自检（自动等健康检查，再跑 api_demo.py）
scripts/selfcheck.sh http://localhost:8000
```

> 说明：`docker-compose.yml` 中 `api` 开启 `init: true`（tini 作为 PID 1 回收
> 孤儿孙进程并转发 SIGTERM），带 healthcheck；`demo` 与 `pause-demo` 复用同一镜像，
> `depends_on: api: condition: service_healthy`，在容器内分别以
> `API_BASE=http://api:8000` 运行 `examples/api_demo.py`（该脚本还会直接运行
> 内置 verbose 样例作为字节级 oracle 做尾缀比对，并包含第 8/9 节暂停/取消断言）
> 与 `examples/pause_demo.py`（暂停专项 45 项断言）。

## 3. 本地直接运行（无 Docker 时）

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
PYTHONPATH=. uvicorn app.main:app --host 127.0.0.1 --port 8000
# 另一个终端：
python3 examples/api_demo.py
python3 examples/pause_demo.py
python -m pytest tests/ -q          # 32 passed（9 策略单测 + 11 原集成 + 12 暂停专项）
```

服务默认运行内置样例 `/app/samples/build_sample.py`（容器内）或仓库
`samples/build_sample.py`（本地，按 `app/manager.py` 相对路径解析），
可用环境变量 `CI_SAMPLE_SCRIPT` 覆盖。

## 4. API 一览

规范前缀 `/api/v1`；同时提供不带前缀的兼容别名（`/jobs...`）。

| 方法与路径 | 说明 |
| --- | --- |
| `GET /healthz` | 健康检查 |
| `POST /api/v1/jobs` | 创建作业并立即开始执行 |
| `GET /api/v1/jobs` | 作业列表（新→旧） |
| `GET /api/v1/jobs/{id}` | 状态快照（状态、退出码、pgid、组内存活 pid、两路 EOF 标志、字节计数、耗时、kill 信号、**暂停相位/剩余时限/暂停段**） |
| `GET /api/v1/jobs/{id}/logs` | 预算策略后的两路日志 JSON（含每流截断标志） |
| `GET /api/v1/jobs/{id}/logs/{stdout\|stderr}/raw` | 单流保留尾缀纯文本 + 截断响应头 |
| `GET /api/v1/jobs/{id}/group` | 实时 `/proc` 进程组快照（pid/ppid/state/cmdline；暂停时成员状态为 `T`） |
| `POST /api/v1/jobs/{id}/pause` | 暂停整组（SIGSTOP）；确认全停后冻结时限；重复/并发请求幂等 |
| `POST /api/v1/jobs/{id}/resume` | 继续整组（SIGCONT）；确认段只扣一次，按剩余时限运行；未暂停时为幂等 no-op |
| `POST /api/v1/jobs/{id}/cancel` | 手动取消（杀组并收尾；已暂停作业同样可取消） |

`pause` / `resume` 同样提供不带前缀的兼容别名（`/jobs/{id}/pause`、
`/jobs/{id}/resume`）。暂停控制的响应示例：

```json
// POST /api/v1/jobs/{id}/pause （首次受理；相位随后由 supervisor 推进）
{
  "job_id": "b86d3ba30ae6", "pause_status": "active",
  "pause_count": 0, "paused_seconds": 0.0,
  "remaining_time_seconds": 29.397, "pause_segments": [],
  "pause_requested": true, "duplicate": false
}

// GET /api/v1/jobs/{id} 在暂停确认后（关键字段）
{
  "state": "running", "pause_status": "paused",
  "remaining_time_seconds": 29.293, "pause_count": 0, "paused_seconds": 0.0,
  "group_live_count": 2,
  "pause_segments": []
}

// POST /api/v1/jobs/{id}/resume 并完成段结算后的 GET 快照
{
  "state": "running", "pause_status": "active",
  "remaining_time_seconds": 29.29, "pause_count": 1, "paused_seconds": 1.308,
  "pause_segments": [
    {"seq": 1, "started_at": "2026-12-03T05:42:30.271614+00:00",
     "ended_at": "2026-12-03T05:42:31.579516+00:00",
     "duration_seconds": 1.308, "ended_by": "resume"}
  ]
}
```

冲突契约：作业不存在 → `404`；作业已终态，或取消/超时收尾已经开始
（`cancel_requested`/`stop_reason` 置位）后调用 pause/resume → `409`
（`{"detail": "job … stop wrap-up (cancel) has started; pause/resume are rejected"}`）。
对已终态作业重复 cancel 仍沿用旧契约返回 `200 {"cancel_requested": false}`。

创建请求：

```json
{
  "scenario": "ticker",
  "time_limit_seconds": 30,
  "log_budget_bytes": 4096,
  "label": "optional-caller-label"
}
```

- `time_limit_seconds`：`> 0` 且 `<= 600`，语义为**运行用时上限**（扣除已确认
  暂停段）；
- `log_budget_bytes`：`>= 2048` 且 `<= 1048576`；
- `scenario`：`build | child-writer | pipe-closed | verbose | hang | failure | ticker`。

状态机：`queued → running → succeeded | failed`（主脚本退出码非 0）；
超时清理收敛后 `running → timeout`；手动取消收敛后 `running → cancelled`；
样例无法启动等异常为 `error`。注意 `timeout/cancelled` 只在“杀组 + 收管”完成后
才成为终态，清理期间状态仍是 `running` 且 `timed_out/stop_reason` 已置位。
暂停是 `running` 内部的正交相位（`pause_status: active|pausing|paused`），
不改变作业顶层状态；暂停中取消/超时仍汇入上述终态。

日志响应示例（预算 2048 的 verbose 作业）：

```json
{
  "job_id": "…", "state": "succeeded", "log_budget_bytes": 2048,
  "total_retained_bytes": 2048, "budget_remaining_bytes": 0,
  "policy": {"min_tail_per_stream_bytes": 1024, "keep_stdout_bytes": 1024,
             "keep_stderr_bytes": 1024, "rule": "…"},
  "stdout": {"content": "…", "retained_bytes": 1024, "kept_tail_bytes": 1024,
             "total_bytes": 29709, "truncated": true,
             "guaranteed_tail_bytes": 1024, "drained": true},
  "stderr": {"content": "…", "retained_bytes": 1024, "kept_tail_bytes": 1024,
             "total_bytes": 29690, "truncated": true,
             "guaranteed_tail_bytes": 1024, "drained": true}
}
```

## 5. 内置构建样例场景

| scenario | 行为 | 用于演示/自测 |
| --- | --- | --- |
| `build` | 主脚本等待 `worker.py quick` 子进程，正常输出后 `BUILD OK`，退出 0 | 正常收尾 |
| `child-writer` | 主脚本打印退出标记后立即 `return 0`；子进程以 0.4s 间隔写 6 行 stdout/stderr（约 2.4s） | **主脚本先退出、子进程继续写日志**；API 可观测到 `leader_exit_code=0` 而 `group_live_count=1` 的多个快照 |
| `pipe-closed` | 主脚本退出；子进程打印最后两行后把 fd 1/2 `dup2` 到 `/dev/null`（关闭管道写端），再 sleep 3s 退出 | **关掉管道继续运行**；轮询可观测到 `stdout_drained=stderr_drained=true` 且 `group_live_count=1`，作业仍不结束 |
| `verbose` | 每流 400 行 × 74B 编号标记（stdout 用 `o` 填充、stderr 用 `e` 填充），共约 29.7 KB/29.7 KB，标记块位于每流末尾 | 2048 预算 → 每流恰好留最后 1024B 且 `truncated=true`；8192 预算 → 4097/4095 分配、总量 8192；与直接运行样例的真实尾缀逐字节一致 |
| `hang` | 主脚本等待 30s 的 hang 子进程（组内 2 个活进程） | `time_limit_seconds=2` → 约 2.1s 后 `timeout`，组收到 SIGTERM（组长 rc=-15），组内存活归零， deadline 前输出被收齐 |
| `failure` | 打印编译错误后退出码 3 | `state=failed, exit_code=3`，stderr 含失败原因 |
| `ticker` | 主脚本等待 `worker.py ticker --ticks 24 --interval 0.25`；子进程每 0.25s 输出编号进度（每 5 条一条 stderr 检查点），约 6s 后 `TICKER BUILD OK` | **暂停/继续演示 workload**：暂停后 `/group` 全部成员 `T`、`remaining_time_seconds` 冻结；继续后按剩余时限跑完 24 条 tick；`pause_demo.py` Flow A 与 api_demo 第 8 节使用 |

## 6. 目录结构

```
app/
  main.py        FastAPI 路由、响应模型、兼容别名、生命周期清理
  manager.py     Job/JobManager、 supervisor 线程、截止时限、暂停请求入口、杀组、收尾判定
  pause.py       PauseTracker 暂停相位机与“确认段只扣一次”的时限记账（纯逻辑、可单测）
  logs.py        StreamLog 有界滚动尾部缓冲（按字节加锁）
  retention.py   预算分配与 1 KiB 保底策略（纯函数）
  procgroup.py   /proc 进程组扫描、killpg 封装（SIGSTOP/CONT/TERM/KILL）
  models.py      Pydantic 请求/响应模型与校验
samples/
  build_sample.py  内置构建脚本（7 种 scenario，含 ticker）
  worker.py        模拟编译子进程（quick/writer/pipe-closer/hang/ticker）
examples/
  api_demo.py      零依赖 API 示例 + 96 项断言端到端自测（含 oracle 字节比对与暂停两节）
  pause_demo.py    暂停专项零依赖演示 + 45 项断言（暂停续跑 / 暂停取消 / 续跑后剩余时限超时）
  curl_demo.sh     curl 分步示例（原有五个场景）
  pause_demo.sh    curl 版暂停后续跑 + 暂停后取消分步演示
scripts/
  selfcheck.sh     等健康检查并运行 api_demo.py
tests/
  test_retention.py  预算策略单测（含 500 组随机不变量）
  test_api.py        TestClient 集成测试（真实进程组，11 个用例）
  test_pause.py      暂停记账纯单测 + 12 个真实进程组集成用例（含确认竞争超时）
Dockerfile .dockerignore docker-compose.yml requirements.txt
```

## 7. 实测结果（暂停功能交付，2026-12-03）

构建沙箱为 Linux 6.8.0-151 / Python 3.11.2，**没有 docker CLI/守护进程、
`/var/run/docker.sock` 不存在、无 sudo**（与基线记录的限制相同）。本轮在
`/tmp/civenv` 中用 get-pip 引导 pip 后按 `requirements.txt` 版本区间实际安装
依赖（fastapi 0.165.0 / uvicorn 0.55.0 / pydantic 2.14.4 / starlette 1.10.0 /
pytest 9.2.0 / httpx 0.29.0，与 Dockerfile 的 `python:3.11-slim` 同系列），
并下载官方 Docker Compose v2.32.4 二进制做编排校验。

编排校验：`docker-compose -f docker-compose.yml config` 在默认 profile 与
`--profile demo` 下均**退出码 0**；默认仅渲染 `api`，demo profile 渲染
`api / demo / pause-demo` 三个服务，build context、ports 8000、healthcheck、
`init: true`、`depends_on: api: condition: service_healthy` 与两个一次性
demo 命令均正确。

真实启动 `PYTHONPATH=/workspace uvicorn app.main:app --host 127.0.0.1 --port 8000`
后，全部关键场景实际跑通：

- `python -m pytest tests/`：**32 passed in ~30s**（9 个 retention 纯单测含
  500 组随机不变量 + 11 个原 TestClient 真实进程组用例 + **12 个暂停专项**：
  PauseTracker 记账 5 个纯单测、ticker 暂停/继续全流程、主脚本先退出后暂停
  幸存子进程、别名路由、暂停后取消+409、续跑后按剩余时限超时、monkeypatch
  模拟“暂停始终未确认停齐”的 deadline 竞争超时）。
- `python3 examples/api_demo.py`（系统 `/usr/bin/python3`，零第三方依赖）：
  **SELF-CHECK SUMMARY: 96 passed, 0 failed，退出码 0**；
  `scripts/selfcheck.sh http://127.0.0.1:8000` 同样 **96 passed, 0 failed**。
  原有 59 项断言（契约 422/404、六种场景、字节级 oracle、超时/取消）全部保持
  通过，新增第 8 节 24 项暂停续跑断言与第 9 节 13 项暂停取消断言。
- `python3 examples/pause_demo.py`：**PAUSE DEMO SUMMARY: 45 passed, 0 failed**，
  三个 Flow 的关键实测数据：
  - Flow A（ticker，limit 30s，暂停约 1.3s）：快速轮询观测到
    `active → pausing → paused`；暂停时 `/group` 两个成员状态均为 `T`；
    `remaining_time_seconds` 连续 5 次采样恒为 `29.293`；5 线程并发 + 1 次
    重发 pause 全部 `200 duplicate=true`；resume 后仅 1 个段
    `duration=1.308s ended_by=resume`；终态 succeeded，
    `wall=8.556s / running=6.242s / paused=2.314s`（含演示侧额外等待，
    `wall - running == paused` 成立），24 条 tick 与 `TICKER BUILD OK`
    全部收齐。
  - Flow B（hang 暂停后取消）：暂停组状态全 `T`；cancel → `cancelled, rc=-15,
    signals=['SIGTERM']`，`/group` live=0，stdout 含 `hang worker` 且两路
    drained；暂停段 `ended_by=cancel` 记 1 次；cancel 后立即 pause/resume
    均 **HTTP 409** 且带中文 detail，终态后仍 409。
  - Flow C（hang，limit 4s，暂停 1.2s 后续跑）：确认时冻结剩余
    `3.394s`；段长 `1.208s`；续跑后约 3.5s 触发超时，终态
    `state=timeout, wall=5.339s, running_duration=4.131s, paused=1.208s`
    ——证明继续时用的是扣除暂停段后的剩余时限，且暂停只扣一次。
  - 竞争用例（pytest 内 monkeypatch 把扫描状态强制为 R，模拟“到时限仍未确认
    停齐”）：作业照常 `timeout`，`pause_count=0 / paused_seconds=0`，
    `duration<4s`，组清空。
- `bash examples/pause_demo.sh`：退出码 0，脚本内联 Python 断言全部输出
  `OK:`（整组 T、记账恒等式、tick 收齐、cancelled/信号/段归属、组空、
  两路 drained），两次 409 响应体正确；`examples/curl_demo.sh` 原有五场景
  不受影响（api_demo 中对应断言全绿）。
- 每轮验证后检查 `pgrep -af 'build_sample|samples/worker'` 无残留进程；
  服务内作业全部终态。

## 8. 设计取舍与未完成事项

- **未在本沙箱实跑 Docker Compose 构建/启动**（环境无 Docker 守护进程、
  无 docker CLI 与安装权限）；已用官方 Compose v2.32.4 `config` 静态校验
  编排文件（两个 profile、含新增 `pause-demo` 服务均通过），而两个 compose
  一次性容器的入口命令（`examples/api_demo.py`、`examples/pause_demo.py`）
  已在与镜像同版本的 Python 3.11 + 同一套依赖版本上对真实 uvicorn 全部
  跑通。带 Docker 的环境执行
  `docker compose up --build -d api`、
  `docker compose --profile demo up --build demo pause-demo`
  即可复现 `96 passed` 与 `45 passed`；这是当前唯一未在本机闭环的环节。
- 暂停在进程层使用 `SIGSTOP/SIGCONT` 整组信号，依赖样例后代留在
  `start_new_session` 建立的组内（内置 `build_sample.py`/`worker.py` 均不
  `setsid`）；与既有组扫描的边界假设一致，服务只运行内置样例、不接受任意命令。
  暂停确认以 `/proc` 状态 `T/t` 为准，轮询粒度 0.1s，因此 `pausing` 窗口
  通常约 0.1–0.2s 且该窗口计入时限；极短时限 + 立即暂停的竞争按需求语义
  处理：时限先到且未确认停齐就照常超时（有专门测试覆盖）。
- 作业注册表、暂停段记录与日志尾部为**进程内内存**实现，服务重启后作业记录
  丢失；本任务要求的是单服务 CI 收尾、按号查询与暂停续跑，未做持久化/多副本
  （如需可加 SQLite/Redis 与日志落盘，`PauseTracker` 已是独立纯逻辑模块，
  便于后续持久化段记录）。
- 收集侧每流只保留最近 `budget` 字节滚动缓冲（预算上限 1 MiB），完整原始日志
  不落盘；API 返回的是策略选定的保留尾缀，截断标志如实标明前缀已丢弃。
- 未加鉴权/多租户与速率限制，定位为可信 CI 网络内的收尾服务；暂停/继续属于
  控制面操作，如需对外暴露，应在反向代理层加认证与 TLS，并考虑对
  pause/resume 增加调用方幂等键（当前幂等由“单 supervisor 线程 + 相位机 +
  请求布尔标志”保证，覆盖并发与重发；跨进程/重启的幂等不在内存实现范围内）。
