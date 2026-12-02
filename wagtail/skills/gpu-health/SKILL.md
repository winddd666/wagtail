---
name: gpu-health
description: 检查 nju-beast RTX 5060 Ti 显卡显存、利用率、温度及白名单算力任务指南
---
# nju-beast GPU 健康检查 SOP

1. 调用 `host_metrics(worker_id="nju-beast")`，读取返回结果中的 `gpus` 字段（型号、利用率 `util_pct`、显存 `mem_used_mb` / `mem_total_mb`、温度 `temp_c`）。
2. 同时查看 `list_workers` 中 `nju-beast` 的 `active_jobs`；如有运行中任务且疑似阻塞，调用 `remote_job_inspect(worker_id="nju-beast", job_id=...)` 查看 CPU 活性和 Python 实时调用栈。
3. 只陈述工具返回的数字，不推测未观察到的进程状态。
