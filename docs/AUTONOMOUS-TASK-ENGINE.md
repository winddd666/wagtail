# Wagtail Autonomous Task & Self-Driving Engine (Phase 3 Design)

> [!IMPORTANT]
> **Status**: Approved design, scheduled for **Phase 3** implementation.
> **Core Goal**: Equip Wagtail with a unified, reliable autonomous engine covering **when to wake up** (**Schedule / 0-LLM Poll / Event Trigger**, decoupled from personal CalDAV calendars) and **how to actually finish open-ended work once awake** (**Creation-time Preflight + 3-Tier Executors + Scoped Delegation `granted_scopes` + Hot Runtime Config `config_manage` + Lease Crash Recovery**).

---

## 一、整体架构全景图

```mermaid
flowchart TB
    subgraph Create["一、接单期 (对话 / MCP 当场完成)"]
        U["用户指令"] --> PF["1. Preflight 现场探路\n(只读验证命令/接口/基准值，拒绝盲目承诺)"]
        PF --> LOCK["2. 固化执行配方 (recipe_json)\n+ 绑定委托权限令牌 (granted_scopes)"]
        LOCK --> DB[("wagtail_core.db\nautonomous_tasks\nautonomous_task_runs\nruntime_config")]
    end

    subgraph Wake["二、三大唤醒引擎 (常驻运行，等待与未命中均 0 Token)"]
        S["1. 定时引擎 (Schedule)\n• One-shot (run_at)\n• 周期 (Cron / daily / weekly)\n• Misfire 补跑/跳过策略"]
        P["2. 轮询引擎 (Poll + 0-LLM Probe)\n• 内置探针: hub_job / tmux_pane / github_pr / http\n• 通用只读探针: remote_cmd_probe (正则/JSON/退出码)\n• 状态快照 diff + 退避 + TTL 过期"]
        T["3. 触发器引擎 (Trigger + EventBus)\n• watcher.* (PR/Issue/网页/RSS/节点)\n• channel.* (微信/TG 入站附件)\n• worker.* (上下线/Job 回调)\n• webhook.* (/internal/watcher/ingest)\n• 字段过滤 + dedup 幂等 + cooldown 防风暴"]
    end

    DB <--> S
    DB <--> P
    DB <--> T

    subgraph Lease["三、可靠调度核心 (SQLite 原子租约 & 预算门控)"]
        GATE{"原子抢占 Lease\n+ 每日预算 / 熔断检查"}
    end

    S -->|"到期"| GATE
    P -->|"探针条件命中"| GATE
    T -->|"事件匹配通过"| GATE

    subgraph Exec["四、三级执行器 + 代码级权限门 (granted_scopes)"]
        GATE --> E1["Tier-A: direct_nudge\n(0-LLM 纯提醒直推)"]
        GATE --> E2["Tier-B: brain_turn\n(轻中度自驱: remote_shell 实验 +\nconfig_manage 热切 / propose_* 提案)"]
        GATE --> E3["Tier-C: worker_agent\n(重活委派: 拉起主力机无头 codexp/agyp\n+ 自动派生关联 Poll 盯完验收)"]
    end

    subgraph Deliver["五、投递与可观测控制面"]
        ROUTER["作息感知投递路由\n(Quiet-Hours 缓冲 / urgent 穿透)"]
        TG["Telegram 主控制台\n(/tasks 面板 / 审批按钮 / 一键回滚)"]
        WX["微信 Outbox\n(按需轻回执)"]
        E1 --> ROUTER
        E2 --> ROUTER
        E3 --> ROUTER
        ROUTER --> TG
        ROUTER -.-> WX
    end
```

---

## 二、上半场：三大任务引擎详细设计（定时 / 轮询 / 触发器）

三类任务统一存储在 `autonomous_tasks` 表中，由常驻进程内的 `AutonomousScheduler`（默认 `tick = 15s`，配合事件直通唤醒）驱动，**不另起新守护进程，也不写入个人 CalDAV 日历**。

### 2.1 定时任务引擎（`kind = "schedule"`）

支持单次定点任务与周期性任务，时间统一显式绑定时区（默认 `Asia/Shanghai`）：

1. **调度表达式（`schedule_spec`）**
   - **`one_shot`**：`{"mode": "once", "run_at": "2026-12-10T22:10:00+08:00"}` —— 执行成功后状态自动转为 `completed`。
   - **`recurring`**：`{"mode": "cron", "expr": "50 9 * * 6", "tz": "Asia/Shanghai"}`（支持标准 5 段 Cron，以及易读别名 `daily@09:50`、`weekly@sun,20:30`、`every@30m`）—— 每次执行完毕后自动计算并推进下一次 `next_run_at`；若达到 `max_fires` 或 `expires_at` 自动转 `completed`。
2. **停机错过窗口策略（`misfire_policy`）**
   - **`catchup_once`（默认，`misfire_grace_s = 3600`）**：在宽限期（1 小时）内**只补跑 1 次**（不把停机期间错过的 N 个周期连环补发），随后对齐到未来的下一个周期点；超过宽限期则记一条 `missed` 记录并跳至下一周期。
   - **`skip`**：严格时效任务，超过宽限期不再补跑，直接告警错过窗口或推进到下一周期。

### 2.2 轮询任务引擎（`kind = "poll"`）—— `0-LLM Probe` 状态机

**核心铁律**：轮询检查期 **绝不调用 LLM**。每个周期只运行确定性的 Python 探针对比 `last_probe_state_json`；只有探针判定 `matched = True`（或触发异常/超时阈值）时，才移交执行器唤醒 Brain。

1. **两层 0-LLM 探针体系**
   - **A. 结构化内置探针（零 Shell 开销）**：
     - `hub_job`：检查 `worker_id` 上的 `job_id` 状态变更（`completed` / `failed`）或运行时长超阈值。
     - `tmux_pane`：只读 `tmux_capture` 指定 `worker_id` + `target` 的末尾 N 行，支持 `regex_match`、`shell_idle`（退回 shell 提示符）、`stalled_s`（输出哈希连续 N 分钟无变化）。
     - `github_pr`：检查指定 PR 的状态跃迁（新 Review 提交、双盲审 `🟢 Ready`、新评论含 `P0/P1`、或被合并/关闭）。
     - `http_check`：请求指定 URL，匹配 HTTP 状态码、JSON 字段比较或正文去噪哈希变化。
   - **B. 通用只读命令探针（`remote_cmd_probe`）**：
     - 在开启 `sandbox_exec` 的节点执行一条**经接单期 Preflight 验证过、符合只读安全墙**的命令（例如查 `nvidia-smi` 显存释放、查 `magpie quota` 恢复、查训练目录产物文件）。
     - 用纯 Python 评估返回结果（0 Token）：`exit_code == 0`、`stdout_regex`、`json_expr` 或 `stdout_changed`。
2. **轮询状态机、退避与收敛**
   - **`trigger_mode`**：`until_match`（默认，命中执行一次即 `completed`）与 `on_change`（特征值相对上次快照变化才触发）。
   - **必填 TTL 与错误退避**：所有 `poll` 任务必须带 `expires_at`（默认 24h，最长 7 天），到期自动转 `expired` 杜绝僵尸轮询；瞬时网络错误按 `interval_s * 2^k`（封顶 15m）指数退避，连续失败达 `max_probe_errors`（默认 5 次）转 `failed` 告警一次。

### 2.3 触发器任务引擎（`kind = "trigger"`）—— 统一事件总线 `EventBus`

将分散信号抽象为标准事件包 `{event_id, topic, source, dedup_key, ts, payload}`：

1. **四大标准事件源**
   - **`watcher.<kind>`**：`UnifiedWatcher` 每次轮询产出的状态跃迁事件。
   - **`channel.<channel>.<type>`**：如 `channel.weixin.attachment` / `channel.telegram.attachment`。
   - **`worker.<transition>`**：`worker.offline`、`worker.reconnected`、`worker.job_finished`。
   - **`webhook.<source>`**：`POST /internal/watcher/ingest` 接收外部采集器的主动推送。
2. **0-LLM 匹配器与三重防风暴保护**
   - **纯 Python 过滤规则（`filter_spec`）**：匹配 `topic` 前缀与 `payload` 谓词，不匹配 0ms 跳过。
   - **幂等去重（`dedup_key`）** + **冷却合并（`cooldown_s`）** + **速率熔断（`max_fires_per_hour`，默认 6 次/小时，超限自动 `paused` 告警）**。

---

## 三、下半场：自驱执行与安全闭环（醒来后怎么把真活干完）

### 3.1 接单即预演（Preflight-at-Creation）
创建任何依赖机器环境或外部命令的任务前，强制在对话当场运行一次只读探针确认节点在线、命令路径与环境变量正确、输出格式可解析，并将验证过的命令与基准读数固化进 **`recipe_json`**；若探路失败，当场向用户报错说明缺失条件。

### 3.2 三级执行器
1. **Tier-A `direct_nudge`（0-LLM 直推器）**：纯定时提醒或简单达标通知，0 Token、毫秒级投递。
2. **Tier-B `brain_turn`（常驻大脑自驱回合，3–10 步）**：在独立会话 `auto-<task_id>` 中唤醒 `WagtailBrain.turn()`，注入任务目标、`recipe_json` 与探针/事件快照，并按 `granted_scopes` 裁剪可用工具集（跑只读实验计算、热改自身配置、增改日程/记忆、或生成 `propose_*` 提案）。
3. **Tier-C `worker_agent`（重活委派主力机 CLI Agent）**：针对跨文件改代码、跑测试套件等重度任务，在主力机隔离分支/工作区启动受控无头 `codexp` / `agyp` 作业，并自动挂接关联 `poll` 盯住退出码收回成果。

### 3.3 接单期范围委托（`granted_scopes`）—— 代码级硬权限门

在 `WagtailBrain._build_registry(ctx, granted_scopes=...)` 代码层按令牌硬裁剪可用工具与参数：

| 自主级别 | `granted_scopes` 示例 | 允许的动作边界（代码硬校验） | 确认时机 |
| :--- | :--- | :--- | :--- |
| **`L0` 观察提醒** | `[]`（默认空） | 全部只读工具（含只读安全墙保护的 `remote_shell`）+ 发送通知 + 写入 `pull_only` 记忆 | 全程自动 |
| **`L1` 调查提案** | `["propose:*"]` | `L0` + 调用 `propose_remote_action` / `propose_tmux_action` / `worker_dispatch` 生成待批准按钮卡片 | 后台完成调查与提案，执行点一次按钮 |
| **`L2` 预授权闭环** | `["config:llm_schedule.night_smart"]`<br>`["calendar:personal"]`<br>`["named_task:worker:task"]` | `L0` + **仅限匹配令牌前缀与键名的具体写操作**（越界写调用直接在 Python 层拒绝） | 接单创建任务时授权一次，到点自动闭环 |

- **防递归与全局预算**：后台回合禁止派生新的 `poll`/`trigger`（仅允许 `depth <= 1` 的单次跟进），全局后台 `brain_turn` 设每日预算上限（默认 `30` 次/天）。

### 3.4 免重启热加载自我配置面（`runtime_config` + `config_manage`）

将可变运行参数（`llm_schedule.*`、`watcher.quiet_*`、`watcher.*_time`、`auto_tasks.daily_brain_budget`）下沉至 `wagtail_core.db` 的 `runtime_config` 表（优先级高于环境变量），通过 `config_manage(get | set | rollback | list)` 免 root、免重启秒级生效，每次修改保留 `prev_value_json` 支持一键回滚。

---

## 四、持久化 Schema 与租约崩溃恢复

放入 [core_state.py](../wagtail/core_state.py) 的 `wagtail_core.db`：

```sql
CREATE TABLE IF NOT EXISTS runtime_config (
    key             TEXT PRIMARY KEY,
    value_json      TEXT NOT NULL,
    prev_value_json TEXT,
    updated_by      TEXT NOT NULL,
    reason          TEXT NOT NULL DEFAULT '',
    updated_at      TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS autonomous_tasks (
    task_id               TEXT PRIMARY KEY,
    title                 TEXT NOT NULL,
    kind                  TEXT NOT NULL,             -- 'schedule' | 'poll' | 'trigger'
    status                TEXT NOT NULL DEFAULT 'active',
    executor              TEXT NOT NULL DEFAULT 'brain_turn',
    granted_scopes_json   TEXT NOT NULL DEFAULT '[]',
    schedule_spec_json    TEXT NOT NULL DEFAULT '{}',
    probe_spec_json       TEXT NOT NULL DEFAULT '{}',
    trigger_spec_json     TEXT NOT NULL DEFAULT '{}',
    recipe_json           TEXT NOT NULL DEFAULT '{}',
    goal_prompt           TEXT NOT NULL DEFAULT '',
    notify_channel        TEXT NOT NULL DEFAULT 'telegram',
    priority              TEXT NOT NULL DEFAULT 'normal',
    project_slug          TEXT NOT NULL DEFAULT '',
    session_id            TEXT NOT NULL DEFAULT '',
    depth                 INTEGER NOT NULL DEFAULT 0,
    next_run_at           REAL,
    expires_at            REAL,
    cooldown_until        REAL,
    lease_owner           TEXT NOT NULL DEFAULT '',
    lease_until           REAL,
    fire_count            INTEGER NOT NULL DEFAULT 0,
    max_fires             INTEGER NOT NULL DEFAULT 1,
    error_streak          INTEGER NOT NULL DEFAULT 0,
    last_probe_state_json TEXT NOT NULL DEFAULT '{}',
    last_result_md        TEXT NOT NULL DEFAULT '',
    created_by            TEXT NOT NULL DEFAULT 'user',
    created_at            TEXT NOT NULL,
    updated_at            TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_auto_tasks_due ON autonomous_tasks(status, next_run_at);
CREATE INDEX IF NOT EXISTS idx_auto_tasks_kind ON autonomous_tasks(status, kind);

CREATE TABLE IF NOT EXISTS autonomous_task_runs (
    run_id          TEXT PRIMARY KEY,
    task_id         TEXT NOT NULL,
    trigger_reason  TEXT NOT NULL,
    input_snapshot  TEXT NOT NULL DEFAULT '{}',
    status          TEXT NOT NULL,
    model_calls     INTEGER NOT NULL DEFAULT 0,
    tool_trace_json TEXT NOT NULL DEFAULT '[]',
    output_md       TEXT NOT NULL DEFAULT '',
    error_text      TEXT NOT NULL DEFAULT '',
    started_at      TEXT NOT NULL,
    finished_at     TEXT
);

CREATE INDEX IF NOT EXISTS idx_auto_runs_task ON autonomous_task_runs(task_id, started_at DESC);
```

- **租约崩溃恢复**：执行前单事务原子抢占 `status='running', lease_until=now+lease_s`；进程重启后扫描过期租约，周期/`poll`/`trigger` 自动恢复 `active`，含 `L2` 写权限的一次性中断任务转 `paused` 通知确认，防止非幂等动作暗中重跑。

---

## 五、Phase 3 分步实施顺序

1. **PR-3A（热配置底座 + 定时与 0-LLM 轮询内核）**：`runtime_config` + `config_manage`、`autonomous_tasks` / `autonomous_task_runs` + 租约恢复、`Schedule` + `Poll`（内置探针 + `remote_cmd_probe`）、`granted_scopes` 权限门、`task_manage` 工具与 Telegram `/tasks` 面板。
2. **PR-3B（统一 `EventBus` 与触发器引擎）**：汇聚 `watcher.*`、`channel.*.attachment`、`worker.*`、`webhook.*` 四路信号，落地 `kind="trigger"` 过滤、幂等、冷却与速率熔断，收敛旧硬编码自动派发逻辑。
3. **PR-3C（`worker_agent` 主力机无头 CLI Agent 委派桥）**：支持派发重度工程任务给主力机隔离工作区的 `codexp` / `agyp` 并自动挂接内部 `poll` 盯完验收。
