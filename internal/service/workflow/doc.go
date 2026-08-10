// Package workflow owns Workflow definitions, command discovery, script execution, durable runs, and recovery.
//
// L2 | 父级: internal/service（L1 见 AGENTS.md）
//
// 成员清单：
//   - service.go / recommend.go / values.go / id.go / errors.go：服务入口、推荐投影、领域值、标识与错误。
//   - command_alias.go / file_sync.go / file_trace.go / template.go：Claude Workflow 文件、run trace、命令别名与模板/JS helper 契约同步。
//   - script_runner.go / runner_node_bootstrap.js / retry.go：JS 执行、节点桥接与重试策略。
//   - run_dispatch.go / run_room_dispatch.go / run_room_admission.go / run_active_replacement.go / run_tool_dispatch.go / run_human_checkpoint.go / run_observer.go / run_resume.go / run_due_dispatch.go / run_serialization.go / run_control.go / run_snapshot.go / run_execution_snapshot.go / run_event_cursor.go：运行分发、Room/tool executor、fenced durable Room dispatch、先持久化意图的 active/detached fresh-attempt replacement、人工检查点、幂等且 CAS-guarded 的异步任务观测与原子 dispatch settlement、按 run 串行且拒绝同步自重入的恢复边界、不可变 cursor 启动恢复、canonical outbox 到期重放与持久 backoff、控制、列表投影、固定水位事件游标与 durable execution/current terminal truth。
//   - event.go：Workflow 事件投影与发布。
//
// [PROTOCOL]: 变更时更新此头部，然后检查父级入口 doc.go（L2）
package workflow
