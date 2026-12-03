# CI Job Finalizer — FastAPI Linux CI 作业收尾服务

构建脚本（主进程）退出后，编译子进程有时仍在运行、仍持有输出管道。本服务用
FastAPI 把“一次 CI 构建样例”包成一个**独立进程组的作业**，持续收取 stdout/stderr，
按作业号提供状态与日志查询，并严格实现收尾判定、超时杀组和受预算约束的日志保留。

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
- **时限与超时**：调用方设置 `time_limit_seconds`。到达时限时若组内仍有存活进程，
  立即记录超时决策（`timed_out=true`、`stop_reason="timeout"`，状态在清理完成前仍为
  `running`），向整个进程组发 `SIGTERM`，2 秒宽限后仍存活则 `SIGKILL`；随后回收
  组长、 join reader，收齐管道残余输出，最终状态才落为 `timeout`。手动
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
docker compose logs -f demo                # 看到 SELF-CHECK SUMMARY: 59 passed, 0 failed

# 方式 B：在宿主机上对已发布的 8000 端口运行零依赖示例/自测
API_BASE=http://localhost:8000 python3 examples/api_demo.py

# 方式 C：纯 curl 分步演示
API_BASE=http://localhost:8000 bash examples/curl_demo.sh

# 宿主机一键自检（自动等健康检查，再跑 api_demo.py）
scripts/selfcheck.sh http://localhost:8000
```

> 说明：`docker-compose.yml` 中 `api` 开启 `init: true`（tini 作为 PID 1 回收
> 孤儿孙进程并转发 SIGTERM），带 healthcheck；`demo` 复用同一镜像，
> `depends_on: api: condition: service_healthy`，在容器内以
> `API_BASE=http://api:8000` 运行 `examples/api_demo.py`（该脚本还会直接运行
> 内置 verbose 样例作为字节级 oracle 做尾缀比对）。

## 3. 本地直接运行（无 Docker 时）

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
PYTHONPATH=. uvicorn app.main:app --host 127.0.0.1 --port 8000
# 另一个终端：
python3 examples/api_demo.py
python -m pytest tests/ -q          # 20 passed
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
| `GET /api/v1/jobs/{id}` | 状态快照（状态、退出码、pgid、组内存活 pid、两路 EOF 标志、字节计数、耗时、kill 信号） |
| `GET /api/v1/jobs/{id}/logs` | 预算策略后的两路日志 JSON（含每流截断标志） |
| `GET /api/v1/jobs/{id}/logs/{stdout\|stderr}/raw` | 单流保留尾缀纯文本 + 截断响应头 |
| `GET /api/v1/jobs/{id}/group` | 实时 `/proc` 进程组快照（pid/ppid/state/cmdline） |
| `POST /api/v1/jobs/{id}/cancel` | 手动取消（杀组并收尾） |

创建请求：

```json
{
  "scenario": "child-writer",
  "time_limit_seconds": 20,
  "log_budget_bytes": 4096,
  "label": "optional-caller-label"
}
```

- `time_limit_seconds`：`> 0` 且 `<= 600`；
- `log_budget_bytes`：`>= 2048` 且 `<= 1048576`；
- `scenario`：`build | child-writer | pipe-closed | verbose | hang | failure`。

状态机：`queued → running → succeeded | failed`（主脚本退出码非 0）；
超时清理收敛后 `running → timeout`；手动取消收敛后 `running → cancelled`；
样例无法启动等异常为 `error`。注意 `timeout/cancelled` 只在“杀组 + 收管”完成后
才成为终态，清理期间状态仍是 `running` 且 `timed_out/stop_reason` 已置位。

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

## 6. 目录结构

```
app/
  main.py        FastAPI 路由、响应模型、兼容别名、生命周期清理
  manager.py     Job/JobManager、 supervisor 线程、截止时限、杀组、收尾判定
  logs.py        StreamLog 有界滚动尾部缓冲（按字节加锁）
  retention.py   预算分配与 1 KiB 保底策略（纯函数）
  procgroup.py   /proc 进程组扫描、killpg 封装
  models.py      Pydantic 请求/响应模型与校验
samples/
  build_sample.py  内置构建脚本（6 种 scenario）
  worker.py        模拟编译子进程（quick/writer/pipe-closer/hang）
examples/
  api_demo.py      零依赖 API 示例 + 59 项断言端到端自测（含 oracle 字节比对）
  curl_demo.sh     curl 分步示例
scripts/
  selfcheck.sh     等健康检查并运行 api_demo.py
tests/
  test_retention.py  预算策略单测（含 500 组随机不变量）
  test_api.py        TestClient 集成测试（真实进程组，10 个用例）
Dockerfile .dockerignore docker-compose.yml requirements.txt
```

## 7. 实测结果（本构建环境，2026-12-02）

构建沙箱为 Linux 6.8 / Python 3.11.2，**没有 docker CLI/守护进程、
`/var/run/docker.sock` 不存在且无 sudo**，因此无法在本机实际执行
`docker compose build/up`；编排文件已用官方 Docker Compose v2.32.4 二进制执行
`docker-compose -f docker-compose.yml config`（默认 profile 与 `--profile demo`
均退出码 0，api/demo 两个服务的 build、ports、healthcheck、`init`、
health-gated depends_on 均正确渲染），Dockerfile 基于 `python:3.11-slim`，
依赖在同版本 Python 3.11 的虚拟环境中按 `requirements.txt` 的版本区间实际安装
（fastapi 0.165.0 / uvicorn 0.55.0 / pydantic 2.14.4）并完成全部运行验证。

真实启动 `uvicorn app.main:app --host 127.0.0.1 --port 8000` 后：

- `python3 examples/api_demo.py`（venv Python 与系统 `/usr/bin/python3` 各跑一次，
  `scripts/selfcheck.sh` 走系统 Python）：**59 passed, 0 failed，退出码 0**。
  覆盖：参数 422/404 契约；`build` 正常收尾；`child-writer` 观测到 20 个
  “组长已 rc=0、组内仍有 1 进程”的轮询快照、作业时长 2.516s、父退出标记先于
  `writer line 06/6`；`pipe-closed` 观测到 14+ 个“双路 EOF 且组存活”快照、
  时长 3.119s；`verbose` 预算 2048 → 两路各 1024B、总量 2048、双截断标志、
  与直接运行样例的尾缀**逐字节相等**，预算 8192 → 4097+4095=8192 且逐字节相等；
  `hang` 时限 2s → `state=timeout, timed_out=true, rc=-15, signals=['SIGTERM'],
  duration=2.118s`，随后 `/group` 活进程数 0，deadline 前日志已收齐；
  `failure` → failed/rc=3；手动 cancel → cancelled/rc=-15/组空。
- `python -m pytest tests/`：**20 passed**（9 个策略单测含 500 组随机不变量 +
  11 个 TestClient 真实进程组集成用例，覆盖契约校验、六种场景、别名路由与取消）。
- `examples/curl_demo.sh`：退出码 0，五个场景终态正确；pipe-closed 轮询清晰显示
  `poll running live=1 out_eof=True err_eof=True` 十余次后
  `poll succeeded live=0`；截断摘要 `stdout total=29709 kept=1024 truncated=True`、
  `stderr total=29690 kept=1024 truncated=True`、`total retained: 2048 budget: 2048`。
- 验证结束后服务内 19 个作业全部终态、无 `build_sample/worker` 残留进程、
  无作业组存活成员。

## 8. 设计取舍与未完成事项

- **未在本沙箱实跑 Docker Compose 构建/启动**（环境无 Docker 守护进程且无
  安装权限）；已用官方 Compose v2.32.4 `config` 静态校验编排文件（两个 profile
  均通过），容器路径的端到端验证需在带 Docker 的环境执行
  `docker compose up --build -d api` 与
  `docker compose --profile demo up --build -d demo`，预期 demo 容器输出
  `59 passed, 0 failed`。除此之外的全部逻辑均已在与镜像同系列的 Python 3.11
  上真实运行验证。
- 作业注册表与日志尾部为**进程内内存**实现，服务重启后作业记录丢失；本任务要求的
  是单服务 CI 收尾与按号查询，未做持久化/多副本（如需可加 SQLite/Redis 与
  日志落盘）。
- 进程组判定依赖样例后代留在 `start_new_session` 建立的组内；内置样例（含
  worker）均不调用 `setsid`。若外部调用方传入会自行脱离进程组且继续持有管道的
  命令，组扫描看不到它——本服务只运行内置样例，不接受任意命令。
- 收集侧每流只保留最近 `budget` 字节滚动缓冲（预算上限 1 MiB），完整原始日志
  不落盘；API 返回的是策略选定的保留尾缀，截断标志如实标明前缀已丢弃。
- 未加鉴权/多租户与速率限制，定位为可信 CI 网络内的收尾服务；如需对外暴露，
  应在反向代理层加认证与 TLS。
