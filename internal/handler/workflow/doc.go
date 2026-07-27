// Package workflow exposes authenticated HTTP handlers for Workflow definitions and runs.
//
// L2 | 父级: internal/handler（L1 见 AGENTS.md）
//
// 成员清单：
//   - handlers.go：Workflow 模板、定义、命令、推荐、运行、恢复、暂停、取消与节点重试端点。
//   - run_events.go：owner-scoped durable event cursor 查询与严格 query 解析。
//
// [PROTOCOL]: 变更时更新此头部，然后检查父级入口 doc.go（L2）
package workflow
