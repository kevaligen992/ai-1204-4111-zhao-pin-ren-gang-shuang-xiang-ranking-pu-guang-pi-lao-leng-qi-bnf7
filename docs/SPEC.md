# 接口契约与数据规范（SPEC）

## 1. SQLite WAL 持久化表结构

数据库初始化时自动开启 `PRAGMA journal_mode=WAL`、`PRAGMA synchronous=NORMAL`、`PRAGMA foreign_keys=ON`。

| 表名 | 所属模块 | 主键与索引 | 核心字段 |
| --- | --- | --- | --- |
| `exposure_impressions` | M4 | `event_id` AUTOINCREMENT；联合索引 `(candidate_id, job_id, event_ts)`、`(candidate_id, employer_id, event_ts)` | `candidate_id`, `job_id`, `employer_id`, `event_type` (`impression`/`skip`/`click`/`apply`), `event_ts`, `slate_id` |
| `feedback_receipts` | M4 | `receipt_id` PRIMARY KEY；`idempotency_key` UNIQUE；索引 `(candidate_id, job_id, created_ts)` | 反馈回执与幂等入账：`event_id`、`candidate_id`、`job_id`、`employer_id`、`event_type`、`event_ts`（事件时刻）、`ingested_ts`（入库时刻）、`anchor_ts`（冷却评估锚点）、`slate_id`（被核验的推荐单据）、`receipt_verified`、`ownership_status`、`late_flag`、`lateness_seconds`、`decision_code`、`rule_version`、`cooldown_before_json`、`cooldown_after_json`、`employer_clearance_json`、`clearances_json`、`receipt_json`（完整回执快照）、`replayed`、`created_ts` |
| `feedback_decision_log` | M4 | `decision_id` AUTOINCREMENT；索引 `(receipt_id)` | 迟到反馈裁定留痕（append-only 依据）：`receipt_id`、`idempotency_key`、双时间戳、`late_flag`、`decision_code`、`rule_version`、`basis_json`（含事件流重放前后冷却快照、归属核验、乱序证据）、`created_ts` |
| `fatigue_clearances` | M4 | `clearance_id` AUTOINCREMENT；索引 `(candidate_id, employer_id, created_ts)` | 冷却解除与雇主连带衰减同步清理台账：`receipt_id`、`scope`（`job_cooldown`/`employer_spillover`）、`anchor_event_ts`、`cleared_at_ts`、`before_state_json`、`after_state_json`、`reason_code` |
| `employer_coldstart_quotas` | M5 | `job_id` PRIMARY KEY | `employer_id`, `target_slots`, `delivered_slots`, `priority_weight`, `deadline_ts`, `active`, `updated_ts` |
| `quota_allocation_runs` | M5 | `run_id` PRIMARY KEY | `total_budget`, `allocated_sum`, `created_ts`, `allocations_json` |
| `slate_issuances` | M7 | `slate_id` PRIMARY KEY | `candidate_id`, `issued_ts`, `requested_k`, `returned_k`, `eligible_count`, `coldstart_slots_used`, `ood_flagged_count`, `metrics_json` |
| `slate_slot_audits` | M7 | `audit_id` AUTOINCREMENT；外键 `slate_id` | `rank_position`, `job_id`, `employer_id`, `bilateral_prob`, `fatigue_multiplier`, `quota_boosted`, `rrf_score` |

### 迟到反馈裁定口径（TRAP-51，`late_feedback_event_time_replay_v1`）

反馈入账区分两条时间轴：`event_ts`（候选真实互动时刻）是疲劳衰减与冷却重放的**唯一排序依据**，保证按事件时刻重放事件流得到同一结果（回放一致）；`ingested_ts`（系统入库时刻）仅作为入账证据，`anchor_ts` 为冷却窗评估锚点（显式 `now_ts`/`evaluate_ts`/`received_ts` 优先，否则取来件与已存事件的最大事件时刻）。

- 报告携带 `slate_id`（或别名 `receipt_id`，即推荐回执单据）时，先核验 `slate_issuances` 存在、`candidate_id` 与报告一致（归属，防伪造）、`job_id`/`employer_id` 命中 `slate_slot_audits`；失败分别返回 `404 receipt_not_found` 或 `400 receipt_ownership_mismatch` / `receipt_job_not_on_slate` / `receipt_employer_mismatch`。不带单据的裸事件保留旧入口兼容（`ownership.status=not_referenced`）。
- 迟到正向反馈按 `event_ts` 插入正确位置后对完整事件流重放，裁定码：`ON_TIME_POSITIVE_RESET`、`LATE_POSITIVE_REPLAY_RELEASED`（重放后冷却解除，同步写 `job_cooldown` 与 `employer_spillover` 清理记录，并以该正向事件为雇主级恢复锚点清除同雇主兄弟岗位的前置溢出衰减）、`LATE_POSITIVE_REPLAY_RETAINED`（事件时间上晚于点击的跳过仍达阈值，冷却按回放真相保留，不按入库时刻强解）、`LATE_POSITIVE_REPLAY_APPLIED`、`NON_POSITIVE_EVENT_RECORDED`、`IDEMPOTENT_REPLAY`。
- 幂等：客户端 `idempotency_key`（兼容 `request_id`/`dedup_key`/`feedback_id` 等别名）经命名空间哈希后 UNIQUE；未提供时按报告内容（候选/岗位/雇主/类型/事件时刻/单据）派生自然键。同键重试返回同一 `receipt_id` 且 `replayed=true`，不重复写事件；进程内 RLock + SQLite UNIQUE/WAL 写锁保证并发入账只落一条。
- 回执与冷却结果在同一事务内由同一重放快照生成，`GET /api/feedback/receipt` 的 `replay_verification` 可随时重放比对。

## 2. HTTP JSON API 契约

所有响应均使用 `application/json; charset=utf-8`。异常时返回 `400`（`invalid_json` / `domain_validation_error`）或 `404`（`not_found`）。

### `GET /healthz`
返回服务版本、`journal_mode`（预期为 `wal`）与 5 张核心表当前行数。

### `GET /routes`
返回全部已注册 HTTP 路由清单（方法、路径、说明）。

### `POST /api/quota`
请求体：
```json
{
  "run_id": "budget_20261204",
  "total_budget": 10,
  "weights": {"job_cs_feed_01": "3.5", "job_cs_ltr_02": "2.5", "job_cs_ads_03": "1.5"},
  "job_employers": {"job_cs_feed_01": "emp_a", "job_cs_ltr_02": "emp_b", "job_cs_ads_03": "emp_c"},
  "now_ts": 1764820800.0,
  "deadline_ts": 1764993600.0
}
```
响应体返回精确守恒的 `allocations` 与 `allocated_sum == total_budget`。

### `POST /api/rerank`
请求体包含 `candidate`、`jobs`、可选 `application_history`、`reference_ts`、`top_k`（默认 5）、`commit_state`（默认 `true`）。
响应体返回：
- `slate`：排序槽位列表（含 `rank_position`、`rrf_score`、`bilateral_prob`、`fatigue_multiplier`、`quota_boosted`、`is_ood`、`channel_ranks`）、`deferred_by_diversity` 与 `metrics`
- `rejected_jobs`：被 M3 硬过滤淘汰的岗位及原因列表
- `ood_flagged_jobs`：被 M2 标记为 OOD 的岗位 ID 列表
- `leaked_history_filtered`：被 M1 过滤的未来时间戳历史投递条数
- `impressions_written`：写入 M4 的曝光条数
- `quota_slots_consumed`：在 M5 扣减的冷启岗位配额映射

### `POST /api/exposure/record`
支持单条交互对象（`candidate_id`, `job_id`, `employer_id`, `event_type`, `event_ts`，可选 `slate_id`、`idempotency_key`/`request_id`、`received_ts`、`now_ts`）或 `{"events": [...]}` 批量写入 M4。

- 批量形态保持原始原子入账契约，响应 `{"written": N}`。
- 单条形态走 TRAP-51 反馈入账入口：响应在保留 `written` 与 `candidate_summary` 的同时，返回 `receipt`（完整 `FeedbackReceipt`）、平铺的 `receipt_id`/`decision_code`/`late`/`in_cooldown`/`cooldown_remaining_hours`/`fatigue_multiplier`、`cooldown_result`（与 `receipt.cooldown_result` 同一快照）、`employer_clearance`、`clearances` 与 `consistent`。

### `POST /api/feedback`
迟到/乱序反馈的富契约入口。请求体同单条曝光事件，并接受单据别名字段 `receipt_id`（指向重排签发的 `slate_id` 推荐回执）与幂等键别名。响应为 `_feedback_response_body`：`{"written", "receipt": {...}, "receipt_id", "idempotency_key", "replayed", "late", "decision", "decision_code", "cooldown_result", "cooldown", "in_cooldown", "cooldown_remaining_hours", "fatigue_multiplier", "employer_clearance", "clearances", "receipt_verified", "consistent"}`。同幂等键重试返回 `replayed=true` 的同一回执。

### `GET /api/feedback/receipt`
查询参数 `receipt_id` 或 `idempotency_key`（兼容 `key`/`request_id`）；返回回执信封并附带 `replay_verification`（按 `anchor_ts` 重放事件流比对冷却快照）。不存在返回 `404 receipt_not_found`，缺少查询参数返回 `400 missing_receipt_lookup`。

### `GET /api/feedback/policy`
返回系统裁定的迟到反馈记录口径 `policy_ruling`（规则版本、双时间轴原则、裁定码、证据表）。

### `GET /api/reconcile`
返回跨模块核账报告 `ReconciliationAuditReport`：
- `consistent`：`true` 当且仅当 `discrepancies` 为空
- 校验 `SUM(slate_issuances.returned_k) == COUNT(slate_slot_audits) == COUNT(slate_linked_impressions)`
- 校验 `SUM(slate_issuances.coldstart_slots_used) == SUM(slate_slot_audits.quota_boosted) <= total_delivered_slots`
- 校验 `quota_total_delivered + quota_total_remaining == quota_total_target`

## 3. CLI 子命令契约

入口命令：`PYTHONPATH=src python3 -m job_bilateral_rerank.cli [--db PATH] [--policy PATH] <subcommand>`

| 子命令 | 说明 |
| --- | --- |
| `demo` | 使用 `sample_data/candidates_jobs_normal.json` 运行两轮重排、曝光衰减排位变化、冷启配额扣减与核账 |
| `degraded` | 使用 `sample_data/degraded_edge_cases.json` 验证极端 logit、OOD 拒识、左闭右开边界与空集安全降级 |
| `rerank --input FILE [--top-k K] [--no-commit]` | 对指定 JSON 样本执行重排 |
| `record-exposure --candidate-id ... --job-id ... --employer-id ... --event-type ...` | 写入单条交互事件（原始 M4 事件日志，返回 `written`） |
| `feedback --candidate-id ... --job-id ... --employer-id ... [--event-type click] [--event-ts ...] [--slate-id/--receipt-id ...] [--idempotency-key ...] [--received-ts ...] [--evaluate-ts/--now-ts ...]` | TRAP-51 富反馈入账：归属核验 + 幂等裁定，输出回执与冷却结果及重放核验 |
| `feedback-receipt (--receipt-id ... | --idempotency-key ...)` | 查询已持久化回执并输出重放一致性核验；未找到退出码 `2` |
| `quota-status` | 输出当前冷启岗位配额余额表 |
| `reconcile` | 输出跨模块核账结果 |
