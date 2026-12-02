---
name: cluster-ops
description: 五机集群巡检、运行中任务调用栈诊断（SIGUSR2）与审批门操作规范
---
# 五机集群巡检与任务操作 SOP

1. 先调用 `list_workers` 查看当前在线节点、Tier、本地权限策略和 `active_jobs`。
2. 对只读诊断可同时并发调用多个 `host_metrics`、`remote_job_logs` 或 `remote_job_inspect`：
   - 三台 VPS（`vps-dmit` / `vps-hytron` / `vps-aliyun`）为 Tier-0 `observe_only`，仅支持状态与遥测查询；
   - `nju-beast` 与 `laptop-arch` 支持 `remote_job_inspect` 采集真实 Python 活跃调用栈（`SIGUSR2`）。
3. 任何启动或取消远程任务必须调用 `propose_remote_action` 生成待审批申请，严禁宣称已执行；待用户确认后再结合实际返回结果续答。
