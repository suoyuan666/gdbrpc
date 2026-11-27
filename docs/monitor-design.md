# gdbrpc GDB 健康监控（gdbrpc-monitor）设计文档

> **状态**：已实施（P1–P6 全部落地，`gdbrpc/monitor/` + server 5 处挂钩 + `gdbrpc-monitor` CLI）。
>
> **实施记录（与原设计的偏差）**：
>
> 1. **client 串包修复强于原方案**（§11.1 前置项）：原方案"消费处按 tag 校验丢弃"，实施为**按 tag 路由到每请求独立信箱**（`client._mailboxes`）——同时消除了并发调用下无超时也会串包的问题；`tag=0` 保留为全局帧（断连唤醒、版本不匹配广播）；迟到帧停入 `_response` 供诊断，不会到达任何调用者。
> 2. **pid 复用防护改为 `proc_start_time`**（§7.1）：emitter 启动时把 `/proc/<pid>/stat` 的 starttime 换算成 epoch 记入 live.json，reader 与清理逻辑直接精确比对。原文用 `emitter.start_time`（emitter 启动墙钟）比对会误判——同一进程里晚启动的 emitter、或任何运行超过容差的进程都会撞上。
> 3. **stop() 的目录清理延迟 5s**（§6.3）：先写 `stopped: true`，延迟删除目录，保证轮询型 reader 能读到 stopped 标记；目录已删但 pid 存活时 reader 报 `monitor_stopped` 而非"已退出"。
> 4. **reports 扫描与增量 API 分离**：`assess()` 内部全量扫 reports.jsonl，增量偏移只暴露给消费者 API `reports(since=...)`（§11）。
> 5. **网络腿未计量**（§1 措辞 vs 实际）：排队积压/命令慢正面归因；网络慢靠排除法 + client/server 日志时间戳对齐兜底；envelope 时间戳仍留在 §14。
>
> **范围**：回答"GDB 卡住了，到底卡在什么上面"——排队积压、命令本身慢（任意类型：转储 / 符号解析 / 批量查询 / 脚本 / shell 子进程）、还是主线程不吐 GIL。**不针对单一命令类型特化**：GDB 内只搬运事实，业务归属全部由 reader 侧可配置规则表给出。


---

## 1. 背景与问题

gdbrpc 的执行链路：远端把 Python 对象（`GdbCommand` / `GdbCommandBatch` / `PythonExec` / `ShellExec`）序列化发到 GDB 内的 server，经 `gdb.post_event()` 投递主线程 event loop 执行。长耗时负载发生时：

- 发起方只能看到"没回来"，分不清网络慢 / 排队积压 / 命令慢；
- RPC 只有一个粗超时（`AsyncExec` 默认 300s，`server.py:73`），超时后不知死活；
- 测试框架只能盲目 sleep，无法感知 GDB 真实状态。

## 2. 目标与非目标

| # | 目标 |
|---|---|
| 1 | **实时可见**：任意时刻知道主线程在干什么（哪条命令、哪个系统层阶段：读 inferior 内存 / 落盘写 / 等 inferior 事件 / CPU 忙）；对命令类型无假设 |
| 2 | **事后可归因**：每请求拆成管道各段（反序列化 → 排队 → 执行 → 各命令耗时），落盘供分析 |
| 3 | **双模式消费**：CLI（终端实时观察 / 导出）+ API（测试框架 `import gdbrpc.monitor`） |
| 4 | **侵入最小**：GDB 内只有哑发射器——只搬运原始事实，零判读；语义全部在 GDB 外 |
| 5 | **故障不外溢**：监控自身任何异常不影响 RPC 业务路径 |

非目标：

- 不做 gcore 内部逐 chunk 进度（需 C 侧埋点，§14）；
- 不覆盖不走 `gdb.execute` 的 C API 内部阶段（由新鲜度信号兜底，§9）；
- 不改 RPC 协议（wire format）；envelope 时间戳列为后续可选项（§14）。

## 3. 现状梳理：gdbrpc 已有的可挂钩点

| 事实 | 位置 | 对监控的意义 |
|---|---|---|
| 请求经 `gdb.post_event(async_exec)` 进主线程 | `server.py:267` | **唯一请求投递点**（`server.py:221` 也 post 但非请求），事件级记账挂这一处 |
| `AsyncExec.__call__` 是主线程执行入口 | `server.py:72-88` | 执行级记账包裹点；内部跑 `Request.__call__` |
| 反序列化发生在 `_process_requests`（连接线程） | `server.py` | 管道第一段 t_recv 的来源 |
| 已有 `_pending_requests` 与 `_counts()` | `server.py` | pending 含执行中请求；queue_depth 须拆 queued/running，不能直接对齐 |
| 已有结构化日志体系 | `utils.py` | 监控不复用（口径不同），实现风格保持一致 |
| `psutil` 已在 `commands.py` 使用但未声明依赖 | `commands.py:29`、`pyproject.toml` | 采样器以 psutil 为**主路径**（跨平台）；Linux 上 procfs 直读增强缺失字段。打包见 §6.4 |
| `GdbCommand`/`ShellExec` 走 `gdb.execute(..., to_string=True)` | `utils.py` | `gdb.execute` 全局包装后自动覆盖，无需逐 Request 改造 |
| `gdbrpc` 命令前缀已注册 | `__init__.py` | 状态查询并入既有 `gdbrpc status`（`commands.py:118`），不新增 monitor 子命令（§6.3） |
| `gdbpy_allow_threads`：`gdb.execute` 期间释放 GIL | binutils-gdb `python.c` | **整个方案成立的支点**：长命令期间监控线程可正常采样 |
| `GdbThread` 经 `gdb.blocked_signals()` 启动（GDB ≥ 13.1，旧版静默回退普通 threading） | `server.py:55,61-69` | emitter 必须复用同一模式；回退时在 status/live.json 标注降级 |
| 已有防重入守卫 `g_socket_server.running` | `commands.py:33,42` | emitter 的 `g_emitter` 单例守卫与其同构（§6.3） |

## 4. 总体架构

```mermaid
flowchart TB
    subgraph R["① 发起：远端控制端 / 测试框架"]
        REQ["Request 对象<br/>（cloudpickle 序列化）"]
    end
    subgraph G["② 执行：GDB 进程（gdbrpc server · 只搬运事实）"]
        direction LR
        subgraph P["请求执行管道（5 个记账点）"]
            direction LR
            RECV["连接线程<br/>反序列化 · t_recv"]
            SUB["派发线程 ×N<br/>t_submit → post_event"]
            ST["主线程 AsyncExec<br/>t_start"]
            EX["gdb.execute<br/>GIL 已释放"]
            DN["t_done<br/>完结报告"]
        end
        EM["emitter 线程（哑 · 独立 daemon）<br/>每 200ms 合并：队列 + 命令栈 + procfs<br/>原子写 live.json / reports.jsonl"]
    end
    subgraph F["③ 落盘：同机文件"]
        FS["live.json（实时快照）<br/>reports.jsonl（完结日志）"]
    end
    subgraph RD["④ 判读：GDB 外（reader / CLI / API）"]
        direction LR
        RD1["HealthReader<br/>classify · assess · wait_idle"]
        CLI["CLI：gdbrpc-monitor<br/>watch / report"]
        API["API：import gdbrpc.monitor"]
    end
    REQ ==>|"socket"| RECV
    RECV --> SUB
    SUB --> ST
    ST --> EX
    EX --> DN
    DN -.->|"记账事件"| EM
    EM ==>|"200ms 原子写"| FS
    FS ==>|"轮询 / 增量读"| RD1
    RD1 --> CLI
    RD1 --> API
    classDef blue fill:#E8F3FF,stroke:#3370FF
    classDef orange fill:#FFF4E5,stroke:#FF8800
    classDef gray fill:#F0F1F2,stroke:#8F9092
    classDef green fill:#E8F8EE,stroke:#34C724
    class RECV,SUB,ST,EX,DN blue
    class EM orange
    class FS gray
    class RD1,CLI,API green
```

注：图中"派发线程"实际是**每请求一个**（连接线程逐请求 spawn，`server.py:454`），不是常驻线程。

> **设计原则：GDB 内 = 哑发射器（数据），GDB 外 = 判读（语义）**。发射器笨到连"我觉得自己卡了"都不判断；这个判断属于外部。


## 5. 模块结构

```
gdbrpc/monitor/
├── __init__.py      # 门面：GDB 内自动暴露 emitter；无 gdb 环境只暴露 reader（import 安全）
├── emitter.py       # GDB 内：记账 API + gdb.execute 包装 + 采样线程 + 文件输出
│                    #   仅此模块延迟 `import gdb`；无 gdb 时 install() 拒绝启动
├── sampler.py       # 采样（io accounting、syscall、wchan、stat）
│                    #   psutil 主路径（跨平台）+ Linux procfs 直读增强；两实现同一输出契约
├── reader.py        # GDB 外：HealthReader——live/reports 读取、新鲜度、
│                    #   classify / assess / wait_until_idle / register_profile（§7.4、§11.2）
├── cli.py           # GDB 外：watch / report / summary 子命令
└── __main__.py      # python -m gdbrpc.monitor
```

emitter 与 reader 分离：emitter 依赖 gdb 与 GDB 内线程模型；reader 必须能在任何普通 Python 进程（测试框架、CI、远端）import，绝不触碰 gdb。

## 6. 集成改动清单（对现有代码的侵入面）

### 6.1 `gdbrpc/server.py`（5 处小改，emitter 未启用时全部 no-op）

1. `_process_requests`（连接线程）：`pickle.loads` 前记 t_recv；`_unpack_payload` 成功后 `monitor.note_recv(request)`。**t_recv 唯一来源**——deserialize_ms 须含反序列化耗时，只在派发线程记账则该段不成立。
2. `_process_requests_core` 开头：记 t_submit → `monitor.note_submitted(request, address)`。
3. `gdb.post_event(async_exec)` → `gdb.post_event(monitor.track(async_exec))`：包装 callable（`TrackedAsyncExec`，不改队列/超时/结果语义）**持有对 async_exec 的强引用**——post_event 只存 callable 本身，靠调用方局部变量保活会在执行前被 GC、请求静默丢失（红线 9）。主线程记 t_start/t_done，finally 检查结果 payload（异常或含 `error` 键的 dict → `error` 字段，§7.2），聚合管道时间戳追加 reports.jsonl。
4. `Server.start()/stop()`：按配置自动 `monitor.emitter.start()/stop()`；stop 侧执行干净关闭（§6.3）。
5. `TimeoutError` 分支（`server.py:342`）与通用异常分支（`server.py:369`）调 `monitor.note_terminal(request, reason)`：落 `t_done: null, state: "dispatch_timeout"|"dispatch_error"` 终态报告，并清理 live.json inflight 条目。

挂钩 5 是"卡死归因"的关键：报告若只写于主线程 finally，则真正卡死的请求——最需要归因的那批——永远不会落盘。派发线程只阻塞在 `get_result` 上，明确知道自己何时超时，还能从 inflight 读到 t_start 有无，区分"未开跑"与"跑了没回来"。两个连带语义：

- **迟到完成**：慢命令（如 gcore 400s）先产生派发线程 300s 超时终态（t_done=null），后由主线程 finally 落完整报告（total_ms≈400s）。同一 tag 两条记录都是合法事实，reader 按 `(session, req_seq, tag)` 关联、按 t_done 有无区分，不做去重合并。
- **全冻边界**：主线程死锁在**不释放 GIL 的 C 代码**里时，派发线程连 `queue.get(timeout)` 都醒不来，挂钩 5 也无法落盘。进程级冻结只有 GDB 外的 F 信号可观测（§9）——reports.jsonl 覆盖"event loop 未跑 / 命令慢 / 超时后迟到完成"，不覆盖进程级冻结。

**并发写者**：主线程 finally 与多个逐请求派发线程可能同时落盘（批量场景真实时序），落盘方式见红线 10，P1 验收含并发用例。

### 6.2 `gdbrpc/monitor/emitter.py`（GDB 内核心）

- **记账状态**：一把 RLock，临界区只读写 dict，禁止 IO / `gdb.*`。内容：在途事件栈、当前请求、`gdb.execute` 命令栈、queued/running 计数。
- **`gdb.execute` 透明包装**：install 替换 `gdb.execute`（入栈/计时/出栈），打 `__gdbrpc_monitor_wrapped__` 标记防双包，uninstall 还原。GdbCommand / GdbCommandBatch / ShellExec 及任何其他代码自动覆盖。包装器自身 catch-all（异常静默放行原调用），且**绝对禁止 stdout/stderr 输出**——GDB 内 stderr 会泄漏进并发 `to_string=True` 的捕获（`server.py:117-123`、`370-372` 即此教训）。包装器与 `track()` 在业务路径上，可靠性只能靠防御性实现（§2 目标 5）。
- **采样线程**：独立 daemon，不集成进 server 线程（监控不与被监控的最可疑组件共命运），复用 `GdbThread`/`gdb.blocked_signals()` 模式（§3）。每 200ms 合并记账快照 + 采样，整行 JSON `os.replace` 原子写 live.json（临时文件同目录）；带单调递增 `seq`、启动时间、采样线程自身 tid（`emitter_tid`，F 带外判别用，§7.3）与 IO 累计计数器（§7.1）；空闲写盘退避至 1s，有在途请求恢复 200ms。
- **GDB 命令**：不新增 `gdbrpc monitor start/stop`——独立启动命令与 server 自动启动并存即**双 emitter**（两个采样线程交替覆盖 live.json：seq 倒退制造假 F 告警、emitter_tid 跳变破坏三形态判别）。状态查询并入 `gdbrpc status`：主线程读共享快照打印一节（`SocketServerStatus` 已有 `get_memory_usage` 先例）。

### 6.3 启动方式

- **单入口**：emitter 生命周期绑定 `Server.start()/stop()`，默认随 server 启动，`gdbrpc start --no-monitor` 关闭。不提供独立启动命令（监控的事实来源是 RPC 请求流，脱离 server 没有记账对象）。
- **防重入守卫**：模块级 `g_emitter` 单例 + 运行标志（与 `g_socket_server.running` 同构）。判据用 **seq 新鲜度**：pid 存活且 seq 近 1s 内有翻新 → 拒绝启动并标 `already running`。seq 判据天然容忍"上次 emitter 崩溃残留"（死 emitter 的 seq 自然停更），守住 stop 未 join、server 半死后重启等生命周期缝隙。
- **干净关闭**：`stop()` 先写 `"stopped": true` + 最终 seq，再删本 pid 目录。必须显式定义：`gdbrpc stop` 停 emitter 而 **GDB 进程仍存活**，若只停线程不清文件，"live.json 停更 + emitter_tid 消失"会被 §7.3 误判为 emitter 死亡。reader 判 F 前先读 stopped 标记，有标记即跳过三形态判别（§7.1）。
- **配置**：`GDBRPC_MONITOR_DIR`（默认 `/tmp/gdbrpc-monitor/<pid>/`）、采样间隔、F 阈值（默认 3s，下限说明见 §7.4）、各层开关、报告轮转阈值。保持最小配置面。
- **权限**：目录 0700、文件 0600——live.json 含完整命令文本，可能带敏感信息。根目录被其他用户抢先创建（EPERM）时降级到 `/tmp/gdbrpc-monitor-$UID/` 并标注；清理失败不阻塞启动。
- **目录清理**：emitter 启动时清理同根下**确认死亡**的 pid 目录——`/proc/<pid>` 不存在，或 `/proc/<pid>/stat` 的 starttime 与 live.json `emitter.start_time` 不匹配（pid 复用，换算见 §7.1）。不做"保留最近 N 个"启发式（并行 CI 存活数可能超过 N，会误删）；读取失败的条目跳过不删。
- **CLI flag**：`--no-monitor` 落在 `StartSocketServer`（argparse 已有 `--port/--host/--debug`）；该 `invoke` 现有实现把 `--debug` 硬编码 `log_level`，新 flag 不复用此模式。

### 6.4 `pyproject.toml` / `__init__.py`

- console script：`gdbrpc-monitor = gdbrpc.monitor.cli:main`；
- `__all__` 增补 reader 侧导出；无 gdb 环境 `import gdbrpc.monitor` 必须成功（CI 回归覆盖）；
- psutil 声明为**可选 extra**（`gdbrpc[monitor]`），不进核心依赖（RPC 路径不需要）。缺失时显式降级——Linux 走 procfs-only、非 Linux 仅记账无采样——在 `gdbrpc status` 与 live.json `sample.source` 可见，不静默。

## 7. 数据契约

### 7.0 消费模型（为什么不是标准生产者-消费者）

emitter 与 reader 之间**不是**标准生产者-消费者：没有逐条交接、消费确认、背压。三种机制组合：

- **live.json = 最后一值快照**：生产者只覆盖当前状态，消费者轮询。寿命短于轮询间隔的阶段可能不可见，`classify()` 语义是"最近一拍的状态"（对本设计的持续归因用途可接受）。**进度判定不依赖瞬时速率**：突发型 IO 在轮询点速率常为 0，live.json 携带单调递增 IO 累计计数器，"在不在动"看计数器增长（§7.4 规则 3）；
- **reports.jsonl = 追加式事件日志**：消费者自持偏移增量读（§11 `since`）；同一 tag 两条记录（超时 + 迟到完成）是日志正常现象（§7.2）；轮转（rename + 新建）由 reader 经 size 回退检测（§11）；
- **心跳 + 带外判别**：`now`/`seq` 心跳只能证明"曾活着"，无法区分"现在死了"的三种死因，判别走内核（`emitter_tid`，§7.3）。

> **没有背压是刻意的**：标准队列的流控会把生产者与消费者的命运绑在一起，违背 §2 目标 5。emitter 的空闲退避依据自身状态自适应，不是消费者反馈的流控；reader 对 emitter 无任何回传。


### 7.1 live.json（实时快照，原子替换，外部唯一轮询点）

```json
{
  "v": 1,
  "pid": 1234, "main_tid": 1234, "now": 1730000000.123,
  "stopped": false,
  "emitter": {"seq": 4213, "start_time": 1730000000.0, "emitter_tid": 1240},
  "rpc": {
    "queued": 2, "running": 1,
    "inflight_truncated": 0,
    "inflight": [
      {"tag": 140234, "type": "GdbCommand", "req_seq": "0017",
       "session": "sess-1a2b3c4d", "state": "running",
       "t_recv": ..., "t_submit": ..., "t_start": ..., "duration_ms": 1523.4}
    ]
  },
  "cmd": {"stack": ["gcore /tmp/x.core"], "current": "gcore /tmp/x.core",
           "current_ms": 1500.1},
  "sample": {"interval_ms": 200, "source": "procfs", "state": "D",
              "syscall_nr": 1, "syscall": "write",
              "wchan": "...", "read_rate_MB_s": 0.0, "write_rate_MB_s": 340.2,
              "read_storage_rate_MB_s": 0.0, "write_storage_rate_MB_s": 339.8,
              "rchar_total": 8246312576, "wchar_total": 3408214425,
              "read_bytes_total": 8231122120, "write_bytes_total": 3397412841,
              "io_scope": "thread", "io_available": true}
}
```

关键语义：

- **时钟口径**：绝对时间戳（`now`、`start_time`、`t_recv/t_submit/t_start`）用 `time.time()`；`duration_ms` 用 `time.monotonic()` 差值（红线 5）；
- **F 主判据 = `seq` 连续 ≥2 次轮询未翻新超过阈值**（默认 3s；与墙钟无关，免疫 NTP 阶跃；下限受空闲写盘间隔约束，§7.4）。`now` 落后本地时间仅作佐证。`now` 与 `seq` 同一次原子写、同生共死——**单靠 live.json 无法区分 F 三形态**，判别走 `emitter_tid` 带外通道；
- **`emitter_tid` 带外判别**：tid 从 `/proc/<pid>/task/` 消失 = emitter 线程死亡；tid 在、阻塞 futex = 主线程持 GIL；tid 在、wchan 非 futex = emitter 自身卡采样/写盘。内核是生产者自我报告之外唯一可信的第三方事实源（§7.3）；
- **`stopped`**：emitter 干净关闭的终态标记（§6.3）。reader 见标记即跳过 F 判别；
- **pid 复用防护**：`emitter.start_time` 是 epoch 墙钟，`/proc/<pid>/stat` 的 `starttime` 是**开机起的 tick 数**——**禁止直接比对**。reader 换算：`btime(/proc/stat) + starttime / SC_CLK_TCK`（HZ=100 → 10ms 粒度，足够）。`emitter_tid` 仅同 pid namespace 内可定位（§9）；
- **`inflight[].state`**：`queued`（有 t_submit 无 t_start）| `running` | `fire_and_forget`（HAS_CALLBACK、timeout=0，合法长期在途、永不终态，显式标记防误判；wait_until_idle 默认排除，§11）。queued/running 分开计数——server `_counts()` 的 pending 含执行中请求，口径不同（§3）；
- **inflight 上限 64 条**：超出折叠为 `inflight_truncated` 计数（批量压测千级并发，防全量重写 IO 放大）；不影响 queued/running 计数准确性；
- **`sample.source`**：`psutil` | `procfs` | `none`——降级可见、不静默（§6.4）；
- **`syscall_nr` per-arch**（`write`：x86_64=1、aarch64/riscv64=64、arm32=4）：按 `platform.machine()` 选表，只需覆盖判读矩阵用到的十几个，其余透传编号；以 `asm-generic/unistd.h` 为准，CI 内核实测校验一次；
- **`io_scope`**：默认 `thread`（`task/<main_tid>/io`，主线程口径，不含连接线程 socket 收发）；内核不支持 per-thread io accounting 时降级 `process` 并标注——此时速率与计数器含 monitor 自身写盘，判读置信度降低（§7.3）；
- **双口径 IO**：rchar/wchar（含 socket、管道、终端）与 read_bytes/write_bytes（只算到达存储层）同源于同一份 `task/<tid>/io`，同拍采样零开销。**差值 = 非落盘 IO**（remote 协议回传、大体积管道输出）——这是矩阵区分"落盘写"与"socket 写"的判别器：**写速率高 ≠ 落盘写**（§7.3）；
- **进度证据 = 累计计数器**（`*_total`，单调递增）：速率回答"这一拍在做什么"（IO 层归因），计数器增长回答"在不在动"（§7.4 规则 3）——对突发节奏免疫；
- 空转语义：无在途请求时 inflight 为空、采样照常、`now` 持续翻新；"文件停止翻新"即 F 信号（§9）。

### 7.2 reports.jsonl（请求完结报告，追加）

```json
{"v": 1, "tag": 140234, "type": "GdbCommand", "req_seq": "0017",
 "session": "sess-1a2b3c4d", "state": "completed",
 "t_recv": ..., "t_submit": ..., "t_start": ..., "t_done": ...,
 "deserialize_ms": 0.4, "queue_ms": 12.7, "total_ms": 5230.1,
 "cmds_ms": 5225.3, "python_ms": 4.8,
 "cmds": [{"cmd": "gcore /tmp/x.core", "ms": 5225.3}],
 "error": null}
```

- **时钟口径**：t_* 为墙钟（供与 client 超时时刻、日志时间戳跨进程对齐，§11.1 第一步依赖）；分段 ms 由 emitter 内部以 monotonic 差值计算落盘。**禁止墙钟绝对值相减得分段**；
- **落盘方式（红线 10）**：每写者 `os.open(O_APPEND)` + 整行拼好后单次 `os.write`（O_APPEND 保证 offset 原子，单次小写入内核保证不交错）；禁止多写者共享带缓冲的文件对象；
- **`state`**：`completed`（t_done 有值）| `dispatch_timeout` | `dispatch_error`（t_done 为 null，挂钩 5 落盘，§6.1）；
- **主键 `(session, req_seq, tag)`**：tag 是 `id(self)`（`utils.py:239`），跨对象可能碰撞，单独不可靠；同一 tag 的 `dispatch_timeout` + 迟到 `completed` 两条属预期，按 t_done 有无区分；
- **分段**：deserialize_ms = t_recv→t_submit；queue_ms = t_submit→t_start；python_ms = total − Σcmds（可能算出小负数，落盘前 clamp 0）；
- **`error` 字段**：既有实现 `Request.__call__` **不抛异常**——payload 可能是 `Exception`/`RemoteError` 实例，**`GdbCommandBatch` 放的是含 `error` 键的 dict**（`utils.py`）。`TrackedAsyncExec` 在 t_done 处检查队列 payload：Exception → `{type, str}` 摘要；**dict 且含非空 `error` 键（批量部分失败）同样记入**——否则批量失败会落成 `completed + error: null`，归因静默失效。不改异常传播行为。

### 7.3 判读矩阵（reader.classify() 规则表，即 CLI 输出语义）

| 读数 | 结论 |
|---|---|
| write 高、read≈0、syscall ∈ {write, writev, pwrite64}、`write_storage_rate` 同步高 | 主线程向**本地存储**写大量数据；归属看 `cmd.current` 与期望签名表（gcore 类 → 写内存转储）。`state: D` 叠加 = IO 层卡住。**速率只定位"落盘写"，业务归属由规则表给出** |
| write 高、read≈0、`write_storage_rate` ≈ 0 | 写 socket / 管道 / 字符设备——remote 回传（`load`、`remote put`）或终端输出，**不是**落盘写 |
| read 高、write≈0、syscall = `process_vm_readv` | 读 inferior 内存 |
| read 高、write≈0、普通 `read`/`pread64`/`readv` | **两可**：procfs 不暴露 fd，分不清"读 inferior mem fd"与"读符号/源文件"；结合 `cmd.current` 归属；`state: D` 叠加倾向 IO 受限 |
| `state: S` + wchan 含 ptrace_stop + continue/step 类请求 | **正常**：同步等 inferior 事件（防误报的关键行） |
| 速率全低 + `state: R` + syscall_nr 空（用户态） | GDB 自身 CPU 忙（符号解析、Python 逻辑），看 `cmd.current` 归属 |
| F + `/proc/<pid>/task/<emitter_tid>` 存在、阻塞 futex | 主线程持 GIL 不让出（§9）或解释器死锁，升级人工介入 |
| F + tid 已从 `task/` 消失 | emitter 线程自身死亡（采样 bug），先排查 emitter，不升级 |
| F + tid 在、wchan 非 futex（存储 IO / 写失败空转） | emitter 自身卡采样/写盘，**不归因主线程**——缺此行会把该形态误判为"持 GIL"，给出相反处置 |
| live.json 含 `stopped: true` | monitor 已主动停止（§6.3），GDB 状态未知，**不进入 F 三形态判别** |
| 打不开 live.json，errno = EACCES/EPERM | **权限不足或属主不符**（目录 0700，reader 与 GDB 不同用户），**不是进程退出**；提示检查属主与 reader 运行用户 |
| ENOENT / pid 消失 / starttime 不匹配 | GDB 已退出（或 pid 复用读到旧目录）；可用 `NSpid` 链检测 pid namespace 错位（§9），错位时结论为"namespace 不匹配"而非"已退出" |

说明：

- **速率只定位 IO 层，不定位业务归属**：classify() 返回 `writing_storage` / `writing_socket` / `reading_inferior` / `reading_files` 等 IO 层事实 + 归属置信度，不是单值断言 "writing_core"。落盘与否由 wchar 与 write_bytes 双口径之差裁决；具体归属由 `cmd.current` 与规则表给出；
- F 三形态靠 `emitter_tid` 带外判别（§7.1）；stopped 是单独一行；
- "continue/step 类"命令集合（continue/step/next/finish/wait 等同步等待 inferior 的命令）属 reader 侧可配置规则表，不在 GDB 内硬编码；
- `wchan` 在 `kptr_restrict=1` host 上返回 `0` 而非符号名，ptrace_stop 行退化为 `state: S` + 命令语义判断（置信度更低）；
- syscall 名解析失败时，相关行退化为 state + 速率判读。

### 7.4 判读结果模型（Verdict）：从"记录"到"结论"

记账、采样与矩阵只回答"GDB 在做什么"（事实层）；消费方需要"**这个请求正常吗，异常在哪**"（结论层）。assess() 不新造事实，只**融合**四类定位坐标：

| 坐标 | 来源 | 定位粒度 |
|---|---|---|
| 哪个请求 | `(session, req_seq, tag)` + `Request.dump()` | 是谁 |
| 哪段管道 | reports 分段（deserialize/queue/cmds/python_ms） | 反序列化 / 排队 / 执行 |
| 哪条命令 | `cmds[]` 每命令耗时 + live.json `cmd.stack` | 执行段内具体命令 |
| 哪个系统态 | classify() + F + emitter_tid 判别 | IO 层 / 持 GIL / 进程级 |

```python
@dataclass
class Verdict:
    level: str      # "healthy" | "watch" | "abnormal"，三级而非布尔
    subject: str    # (session, req_seq, tag) 或 "event-loop" / "emitter" / "process"
    evidence: list  # 证据链：每条 = 定位坐标 + 读数 + 命中的规则名
```

**healthy（满足其一）**：

1. 请求已有 `completed` 终态报告；
2. 行为与期望签名一致且有进度证据（gcore 类运行中 `write_bytes_total` 持续增长）；
3. **进度证据独立成立**：自上次轮询任一累计 IO 计数器有增长即"活着"——慢不是异常，停滞才是。速率不作进度判定（突发型负载在轮询点速率常为 0，以速率判进度会冤枉健康请求）。

**abnormal（满足其一）**：

1. 终态报告 `state ∈ {dispatch_timeout, dispatch_error}`；
2. F + 主线程持 GIL，且**单次连续持 GIL 时长**超过该类型的 `gil_ok`；
3. 运行时长超过该类型的时长上界，**且**无进度证据。

**watch（中间态）**：无进度证据但未破上界（继续观察）；或有进度但签名不符（新命令类型没配期望表）——evidence 须说明命中/缺失了哪条。

**期望签名表：把"人看 dump 分辨请求"形式化成配置——通用机制，不是 gcore 专用**。reader 侧可配置规则（dict/YAML 均可）：每行按 `(type, cmd/源码正则)` 匹配请求类别，给出期望 IO 签名、时长上界与 `gil_ok`；匹配不到落默认行。随包默认 profile 覆盖常见负载，新增命令类型只需加行、不需改代码（运行时注册见 §11.2）：

| 请求匹配（type + cmd/源码正则） | 期望 IO 签名 | 时长上界 | gil_ok（单次连续持 GIL 上界） |
|---|---|---|---|
| GdbCommand，`^gcore\|^nxgcore`（示例：dump 类落盘） | write_storage 持续高于阈值 | 配置值 / 历史 p95 | 配置值（≥ F 阈值；须覆盖命令前后的记账段） |
| GdbCommand，`^(c\|continue\|s\|step\|finish\|wait)`（同步等 inferior 类） | S + ptrace_stop | 无 | 配置值（≥ F 阈值） |
| GdbCommandBatch | 逐命令签名叠加 | 配置值 | 配置值（≥ F 阈值） |
| ShellExec（shell/`!` 分支） | 无签名要求——子进程 IO 不计入 gdb 口径（§9） | 配置值 | 配置值（≥ F 阈值） |
| PythonExec | 无 IO 签名（纯 Python 段，只靠时间上界） | 配置值 | 配置值（≥ F 阈值） |
| *（默认行） | 无签名要求 | server 默认超时 300s | 配置值（≥ F 阈值） |

`gil_ok` 按**单次连续持 GIL 时段**计量（F 触发后连续无让出超过 `gil_ok` 才判 abnormal），不按全生命周期累计——gcore 前后的短暂 Python 记账段合法存在，不应触发。

**`gil_ok` 与 F 阈值的分辨率约束**：F 阈值是**观测通道的物理下限**（必须大于空闲写盘间隔 1s + 轮询间隔 + 余量，否则空闲期假触发）；`gil_ok` 是**类型作者的正常性声明**，但判据只能经 F 通道观测（reader 看不见 GIL 内部，唯一时钟是 seq 停更）。因此：

- **有效判定线 = max(gil_ok, F 阈值)**。`gil_ok < F 阈值` 的配置不可执行：区间 `(gil_ok, F 阈值)` 内的违约静默丢失且不留证据；
- `register_profile()` 对 `gil_ok < F 阈值` 的签名行**抛 ValueError**（显式失败好过静默失效）；
- 语义化表述：**结论粒度不能细于观测通道分辨率**——gil_ok 是标在 F 这把尺子上的刻度，不能画在最小刻度以下。

可选增强（首版可只做静态配置）：reports 历史 p95 作自适应上界；签名自学习（同类型已完成报告聚合众数 classify 形态 + p95，自动生成签名行）。学习值**只作 watch→healthy 的升级依据**，abnormal 仍以显式配置为准——"历史一直这样"证明不了"应该这样"。

**诚实边界**：

- 纯 Python 段没有任何外部进度信号，正常性**只能**靠期望表的时间上界——没有期望表就没有资格下结论（"正常是类型相对的"）；
- **短于 F 阈值的持锁违约不可判、不留证据**（固有粒度损失。可选补强：live.json 记 `last_seq_stall_ms`，让阈值内短暂停更留证据、不参与定级）；
- Verdict 是"证据 + 置信度"，不是布尔真值。期望表未覆盖的类型只给 watch——判读在外（§4）意味着"正常"的定义是配置出来的，monitor 不假装知道所有命令的合理耗时。

## 8. 并发红线（实现时逐条对照）

1. 共享状态一把 RLock；临界区内禁止 IO、禁止任何 `gdb.*` 调用；
2. 采样线程、连接线程读共享状态只碰纯 Python dict，**绝不调 gdb API**（GDB API 仅主线程安全）；
3. emitter 线程整体 catch-all + 退避：单拍失败标 `sample.unavailable`，心跳继续，不外抛、不重启 GDB；
4. `track()` 不改 AsyncExec 的队列/超时/结果语义——只加时间戳；
5. **时间口径**：绝对时间戳用 `time.time()`（procfs starttime 比对须先换算，§7.1）；时长/分段用 `time.monotonic()` 差值（免疫 NTP 阶跃）。不混用，禁止墙钟相减得分段；
6. 采样线程复用 `GdbThread`（`gdb.blocked_signals()`，`server.py:55`），不得裸 `threading.Thread`；
7. `gdb.execute` 包装器与 `track()` 自身 catch-all，且**绝对禁止 stdout/stderr 输出**——stderr 会泄漏进并发 `to_string=True` 的捕获（`server.py:117-123`、`370-372` 先例）；
8. emitter 主循环最外层 catch-all：线程存活是 F 信号语义的前提（§7.1/§7.3），结构级 bug 不得导致线程退出；
9. 包装 callable **强引用** AsyncExec：post_event 只存 callable 本身，靠调用方局部变量保活会在执行前被 GC，请求静默丢失；
10. **reports.jsonl 并发写**：每写者 `os.open(O_APPEND)` + 整行单次 `os.write`；禁止共享带缓冲文件对象、禁止分段多次 write。

## 9. GIL 语义与覆盖边界（诚实声明）

- **覆盖良好**：凡经 `gdb.execute` 的命令（gcore、info 等），GDB 在 C 层执行期间释放 GIL（`gdbpy_allow_threads`）→ 采样正常、速率可信。
- **覆盖受限**：请求纯 Python 段、或未包裹 `gdbpy_allow_threads` 的 C API——主线程持 GIL，emitter 被压住，`now` 停更。这不是缺陷而是第二信号：**F 触发 = 主线程在未包装路径不让出**，恰好覆盖没被包装到的卡点。F 检测"心跳停止"（二元事实）；gil_ok 的定量判定以其为唯一时钟，受分辨率约束（§7.4）。
- **全冻边界**：主线程死锁在不释放 GIL 的 C 代码里 → 所有 Python 线程（含派发线程）被压住，挂钩 5 的终态报告也无法落盘，只有外部 reader 的 F 信号可观测。**死亡检测没有盲区**：死锁 = 永久持锁 = seq 永久停更，F 必然触发（F 阈值是告警延迟，不是检测盲区；短于阈值的"卡顿"不构成死亡）。
- `ShellExec` shell 分支是子进程：IO 不计入 gdb 进程口径，速率低属正常，结论结合 `cmd.current`。
- remote target 同样成立：读 inferior 走 socket `read()` 计入 rchar；socket 回传（`load`/`remote put`）在双口径差值上表现为"非落盘 IO"（§7.1）。
- **mmap 写盲区**：mmap 落盘不经过 `write()`，双口径（速率与累计）均不可见。gcore 等 write() 型不受影响；mmap 型负载的进度证据退化为纯时间上界。
- **非 Linux host**：无 procfs → F 带外判别、`wchan`、`syscall_nr`、per-thread io 均不可用。classify() 退化为 psutil 进程级 + `cmd.current`；F 只能报 `stale` 且成因未知。完整矩阵仅 Linux 成立（固有损失，非实现缺陷）。
- **pid namespace 边界**：`pid`/`emitter_tid` 是写入方 namespace 视角。reader 与 GDB 跨 namespace（GDB 在容器内、reader 在宿主机读挂载的 `/tmp`）时 `/proc` 定位与 F 判别失效——reader 用 `/proc/<pid>/status` 的 `NSpid` 链检测错位，报 `namespace_mismatch`，**不判"已退出"**（§7.3）。完整判读形态要求同 namespace。

> **反例警告**：不要拿 `parse_and_eval` 举例——binutils-gdb `python.c` 的 `gdbpy_parse_and_eval` 已包裹在 `gdbpy_allow_threads` 内，是释放 GIL 的；多数细粒度 C API 如 `gdb.Value` 字段访问才未包裹。是否包裹随 GDB 版本演进，落地时以所用版本源码核实，不引用行号。


## 10. CLI 模式

```bash
# 实时观察（等价 watch -n1 cat live.json，但做 classify 与新鲜度告警着色）
gdbrpc-monitor --pid 1234 watch
gdbrpc-monitor --dir /tmp/gdbrpc-monitor/1234 watch --interval 1

# 拉取/追踪完结报告
gdbrpc-monitor --pid 1234 report --follow

# 单次快照（供脚本/CI 消费，--json 输出原始契约）
gdbrpc-monitor --pid 1234 summary [--json]

# GDB 内（主线程安全，读共享快照；monitor 状态为 gdbrpc status 的一节）
(gdb) gdbrpc status
```

实现要点：pid → 目录自动发现（扫描监控根目录），并用 `emitter.start_time` 与 `/proc/<pid>/stat` 的 starttime 比对（换算 §7.1）防 pid 复用误读旧目录；watch 每拍输出一行摘要（队列深度 + 当前命令 + verdict 等级 + 证据链首条 + F 状态）。

## 11. API 模式（测试框架视角）

```python
from gdbrpc.monitor import HealthReader

r = HealthReader(pid=1234)              # 或 HealthReader(dir=...)
r.snapshot()                            # dict，即 live.json 内容
r.classify()                            # IO 层事实 + 置信度："writing_storage" /
                                        # "writing_socket" / "reading_inferior" /
                                        # "reading_files" / "waiting_inferior" /
                                        # "cpu_busy" / "stale" / "idle" /
                                        # "permission_denied" / "monitor_stopped" /
                                        # "namespace_mismatch"
r.assess()                              # -> Verdict（§7.4）：三级结论 + 证据链
r.assess(request=req)                   # 绑定 Request 对象定位（req_seq/session_uuid 由
                                        # client.call() 填充，§11.2）
r.assess(tag=..., req_seq=...)          # 裸主键形式（无 Request 对象时）
r.register_profile([...])               # 运行时注册期望签名行（§7.4/§11.2）；
                                        # gil_ok < F 阈值抛 ValueError；未注册类型落默认行
r.is_fresh(max_age=3.0, polls=2)        # F 检测：seq 连续 polls 次未翻新（§7.1）；
                                        # live.json 含 stopped 标记时不判 stale
r.wait_until_idle(timeout=600)          # 替代盲目 sleep；超时抛 MonitorTimeout，
                                        # 附 assess() 的 Verdict 现场（不是裸 classify）
r.wait_request(request=req, timeout=600, abort_on=("abnormal",))
                                        # 单请求监护：healthy+有进度 → 继续等；
                                        # 命中 abort_on → 提前返回/抛出，不等满 timeout
r.reports(since=None)                   # 迭代 reports（增量）；同一 tag 可能有两条；
                                        # 半截尾行跳过续读；轮转（size < offset）重置
                                        # offset 并按主键去重
r.request_profile(request=req)          # 单请求分段延迟；主键 (session, req_seq, tag)
# fire-and-forget（HAS_CALLBACK）合法长期 inflight（§7.1）；wait_until_idle 默认排除
```

典型用法（pytest）：

```python
client.call(GdbCommand("gcore /tmp/x.core"), timeout=600)
except TimeoutError:
    print(reader.classify())    # "writing_storage"（且 cmd.current 是 gcore）→ 慢，不是死

client.call(GdbCommandBatch(["info threads", "bt all"]), timeout=120)
except TimeoutError:
    print(reader.assess())      # CPU 忙还是排队积压，classify + 签名表共同裁决

class MyDumpCommand(Request):
    def __call__(self, result):
        result.put(gdb.execute(f"gcore /tmp/dump-{self.target_pid}.core", to_string=True))

reader.register_profile([MyDumpRow])    # 作者声明自己类型的期望签名
req = MyDumpCommand(1234)
client.call(req, timeout=600)
print(reader.assess(request=req))       # call() 已把主键填进 req 对象，可直接判读
```

### 11.1 TimeoutError 处置流程

gdbrpc 有**三个独立超时**，处置前先分清是哪个：

| 层 | 位置 | 超时后 |
|---|---|---|
| client | `client.py`（`call(timeout=...)`） | 抛 `TimeoutError`；server 不受影响，请求可能仍在跑 |
| server 派发 | `server.py:342`（AsyncExec 默认 300s） | 派发线程发错误响应 + 挂钩 5 落 `dispatch_timeout` 终态报告 |
| F 阈值 | monitor 自身 | 非超时，新鲜度信号（§7.3） |

注意既有行为：server 派发超时发给 client 的 `error_msg` 是普通字符串（`server.py:363`），client 只对 `RemoteError` 抛异常（`client.py:377`）——**server 超时会以字符串结果返回，调用方必须检查类型**。

client `TimeoutError` 后的三步：

1. **查终态**：按 `(session, req_seq, tag)` 查 reports——`dispatch_timeout` → server 已放弃（queue_ms 大 = 积压、cmds_ms 大 = 命令慢、t_start=null = 没开跑）；`completed` 迟到 → 慢不是死；仍 inflight → 进程活着，进入 2；
2. **assess() 决策**：healthy + writing_storage → 不重试，等或加大超时；healthy + waiting_inferior → 合法等 inferior（真挂还是慢是固有边界）；abnormal + F → 升级人工，重试无意义；abnormal + stale → 进程已退出；watch → 带证据人工看。`permission_denied` / `monitor_stopped` / `namespace_mismatch` → 先解决观测前提，不进正常处置分支；
3. **恢复**：重试前先处理 client 连接污染——**gdbrpc 现存 bug（与 monitor 无关，但 API 模式以其修复为前提）**：`_response` 队列按到达顺序而非 tag 消费（`client.py:208/344`），超时后的迟到响应会被下一个 `call()` 当作自己的结果（跨请求串包），且 `_pending_requests[tag]` 超时后不清除（漏匹配 + 泄漏）。已用脱离 GDB 的最小复现验证：串行调用即可触发。修复 = 消费处按 `rs.tag` 校验丢弃不匹配 + 超时清除 pending；**拆独立 issue/PR 在 P4 前落地**。修复前 diagnose 超时后应清理队列或重连，并确认 live.json `queued==0` 再重试。

### 11.2 Request 子类绑定：从"请求对象"到"判读对象"

客户端与 GDB 的通信是 in-band（socket + post_event）；monitor 是**带外**通道（文件系统，不经主线程）——GDB 卡死时 in-band 恰好失联，带外仍能回答"GDB 在干什么"。

**请求对象本身就是判读主键**：`tag = id(self)` 构造即有（`utils.py:239`）；`req_seq`/`session_uuid` 由 `client.call()` 发送前填充（`client.py:282-285`）。只要 `call()` 已发起（含超时抛异常后），用户手里的对象就携带 reader 定位所需的全部信息：

```python
reader.assess(request=req)   # 提取 (session, req_seq, tag) → 查 live/reports → 融合坐标 → Verdict
```

- **绑定须在 `call()` 之后**：之前 `req_seq=None` 退化为按 tag 粗匹配（会碰撞）——reader 显式抛错，不静默降级；
- **同机前提**：reader 与 client 同进程（共享 req 对象）。远程场景由 §14 `MonitorStatusRequest` 解决（本期不做）；
- **session 复用**：重连后 session_uuid 变化，旧 session 的 reports 仍按完整主键回查。

**期望签名表的运行时注册**——谁继承 Request 定义新工作负载，谁最清楚它的合理耗时：

```python
reader.register_profile([
    SignatureRow(type="MyDumpCommand",   # 按 Request 类名匹配
                 cmd_re=None,            # 可选：再按 cmds[] 命令正则细分
                 io="write_storage",     # 期望 IO 签名（classify 语义词，§11）
                 time_bound=120,         # 时长上界
                 gil_ok=5.0),            # 单次连续持 GIL 上界（≥ F 阈值，否则 ValueError）
])
```

- **emitter 对自定义子类零改造**：类名、`dump()` 字段（可 JSON 序列化的属性自动上报）、`__call__` 内每次 `gdb.execute`（透明包装进 cmd 栈与 `cmds[]`）均已可见；
- **SignatureRow 字段全可选，判读强度三档（可叠加）**：① `io` 签名（最强——"在动且动得像"，不符 → watch）；② `time_bound`/`gil_ok` 时间上界（无 IO 证据的纯 Python/等待类靠它）；③ 全缺省 = 默认行。`io` 是 classify 的**语义词表**——作者声明**意图**（"这类请求重落盘"）而非机制细节。只给时间上界完全合法，但去掉 `io` 会丢"在动但动得不对"（该等 inferior 的命令在 CPU 空转）的判读能力；
- **未注册类型不误判**：落默认行 + 进度证据独立成立（§7.4 规则 3）；无签名可用时最高只给 watch；
- **不同形态对应不同签名行**：包 `gdb.execute` → IO 签名判；纯 Python 段 → 只靠时间上界；`__call__` 起子进程 → 签名行写"无 IO 签名要求"（§9）。

三种结合模式（API 均接受 `request=req` 或裸主键）：

1. **超时诊断**（事后）：`except TimeoutError: assess(request=req)`——区分"慢"与"死"（§11.1）；
2. **活跃监护**（事中，推荐）：在途期间 `wait_request(abort_on=("abnormal",))`——healthy 且有进度 → 继续等（自适应超时，慢不是异常）；命中 abnormal → 提前返回附 Verdict。取代"盲目 sleep + 固定超时"两种旧模式；
3. **事后断言**（回归测试）：`request_profile` 断言 `queue_ms < X`（排队积压回归）、`cmds_ms` 与秒表一致（性能回归）。

## 12. 实施步骤与验收标准

| 阶段 | 内容 | 验收 |
|---|---|---|
| P1 记账 | emitter 骨架 + server 5 处挂钩（含连接线程 t_recv）+ reports.jsonl | 四段耗时与秒表 ±5%；超时请求落 dispatch_timeout 终态；迟到完成产生两条可关联记录；**并发落盘无行交错**（红线 10）；t_* 墙钟与外部日志对齐（< 1s） |
| P2 实时 | execute 包装 + live.json + gdbrpc status 集成（含干净关闭） | gcore 期间 watch 可见 read→write 阶段推移；空载 10 分钟无感知 CPU；**重复 start 被 seq 守卫拒绝**；**stop 后带 stopped 标记且目录清理，reader 无 F 误报** |
| P3 采样 | sampler.py（psutil 主路径 + procfs 增强，同契约） | 速率与 strace 一致；syscall per-arch 映射可用（含 aarch64）；累计计数器与 /proc 直读一致；无 psutil 降级可见；非 Linux 不崩、退化符合 §9 |
| P4 reader | HealthReader + classify + assess + wait_* + register_profile + Request 绑定（**前置：client 串包修复已独立落地**） | F 信号可复现且 emitter_tid 判别可区分三形态；**突发型 IO 凭累计计数器判 healthy**；**gil_ok < F 阈值的注册被拒**；验收场景 assess healthy、构造超时场景 abnormal 且 evidence 指向对应命令段；非 dump 类负载按默认 profile 可下结论；自定义子类注册后可判、未注册只给 watch；EACCES → permission_denied |
| P5 CLI | gdbrpc-monitor 三子命令 + 自动发现 | 同机、跨目录、多 GDB 实例并存可用 |
| P6 回归 | 无 gdb import 成功、双包幂等、uninstall 还原 | 现有 tests 全绿；新增 monitor 单测含通用性用例（同一 assess 路径覆盖四类命令，不依赖 gcore 条目） |

验收基线场景（复用 stresstest 思路），证明通用而非 gcore 专用：

1. **dump 类**：对 sleep 的 inferior 真跑 `gcore`，构造"排队 2s + gcore 5s + Python 循环 1s"，P1~P4 完整还原三段；
2. **非 dump 类**（同一机制、零新代码）："批量 `info threads` 3s（CPU 忙）+ ShellExec `sleep 3`（子进程，速率全低）+ PythonExec 循环 1s（纯持 GIL，gil_ok 内合法）"，assess 依次给出对应结论，不借助任何 gcore 特化逻辑。

## 13. 风险与缓解

| 风险 | 缓解 |
|---|---|
| `gdb.execute` 包装被其他代码再包装/冲突 | 标记位防双包；uninstall 还原；文档声明兼容顺序 |
| emitter 线程在 GDB 退出时阻塞 | daemon 线程随进程终止；不做清理依赖 |
| 双 emitter 并存（重复 start / 生命周期缝隙） | 启动单入口 + `g_emitter` 单例守卫；判据为 seq 新鲜度，容忍崩溃残留 |
| server 主动 stop（GDB 仍存活）被误报 emitter 死亡 | 干净关闭写 stopped 终态标记，reader 跳过 F 判别（§6.3/§7.1） |
| reports.jsonl 多写者交错 | 每写者 O_APPEND + 整行单次 `os.write`（红线 10）；P1 验收含并发用例 |
| procfs 缺 io accounting（内核配置） | `io_available: false` 降级，判读退化为 syscall/wchan/state |
| 降级到 process 级 io_scope 时自身写盘污染 | live.json 标注"含 monitor 自身写盘，置信度降低"；inflight 上限控制写盘量 |
| inflight 全量重写 IO 放大（千级并发） | 上限 64 + `inflight_truncated` 折叠计数（§7.1） |
| 突发型 IO 在轮询点速率为 0，误判"无进度" | 进度证据用累计计数器（§7.4 规则 3），速率只作 IO 层归因 |
| `gil_ok < F 阈值` 配置静默失效 | register_profile 抛 ValueError（§7.4）；F 阈值下限文档化 |
| 多 GDB 实例互相干扰 | 目录按 pid 隔离；reader 支持多实例并存 |
| 主线程写报告与 emitter 写 live 竞争 | 不同文件、各自原子写，无共享句柄 |
| pid 复用读到旧目录 | live.json 记 emitter.start_time，与 `/proc` starttime 换算比对（§7.1） |
| reader 与 GDB 不同用户，EACCES 误判"已退出" | errno 分流：EACCES/EPERM → `permission_denied`（§7.3） |
| reader 与 GDB 跨 pid namespace | NSpid 链检测 → `namespace_mismatch`，不判退出；同 namespace 为显式边界（§9） |
| 陈旧目录清理误删存活实例 | 只清理确认死亡的目录（§6.3），不做"最近 N 个"启发式；优雅自清理互补 |
| NTP/时钟阶跃造成 F 误报或分段失真 | F 主判据 seq 未翻新（与墙钟无关）；分段用 monotonic（红线 5） |
| 大响应回传的 socket IO 污染速率 | 主线程 per-thread io；不支持时降级并标 `io_scope` |
| 速率被过度归因（写速率 ≠ 写 core） | 双口径判落盘与否；归属由 reader 结合 `cmd.current` 给出并标注置信度（§7.3） |
| 进程级全冻时 GDB 内无法落盘 | 外部 reader F 信号兜底；边界在 §6.1/§9 声明 |
| emitter 线程自身死亡造成 F 误判 | live.json 记 emitter_tid，`/proc/<pid>/task/` 带外判别三形态（§7.3）；主循环 catch-all（红线 3/8） |
| 磁盘满（ENOSPC）写失败 | emitter 空转属 F 形态 3 变体，reader 归因 emitter/存储；不外溢业务路径 |
| mmap 落盘型负载 IO 不可见 | 双口径均测不到，进度证据退化为时间上界；§9 显式声明 |

## 14. 后续可选项（本期不做）

- **envelope 时间戳**：远端序列化前打 `t_send`，client 侧段延迟进管道归因（需协议微调）；
- **`MonitorStatusRequest`**：把监控事实经 RPC 回传给**远程**测试框架（同机场景 client 直接 import HealthReader，无需此通道）。设计约束：
  1. **连接线程直接服务，不过主线程**——走 event loop 会被排在被诊断的长命令后面（gcore 700s 时恰在最需要的时刻不可用）；读文件是纯 IO、不碰 gdb API（符合红线 2）；
  2. **回传原始契约，不回传结论**——live.json 原文 + reports 增量，verdict 由 client 侧用同一套 HealthReader/assess 计算；签名表属场景作者（client 侧），server 侧下结论会破坏"判读在外"并制造第二个会漂移的判定路径；
  3. **全冻场景 in-band 必死**（连接线程同样被 GIL 压住，§6.1），远程场景由用户经 ssh + `gdbrpc-monitor --dir ... summary --json` 兜底，不做协议级心跳。

  明确拒绝的形态：server 主动 push（独立 socket / 周期状态帧）——与文件通道职责重复、把 transport 耦合进监控、需改 wire format。pull 的解耦是优点，不换 push；
- **`Client.call(..., diagnose=True)` 语法糖**：client 超时时自动拉取事实（同机走本地 reader、远程走 StatusRequest）并 assess，Verdict/evidence 附在超时异常上抛出。零协议改动，纯 client 侧实现；
- **gcore C 侧埋点**（binutils-gdb 侧改动，独立立项）。
