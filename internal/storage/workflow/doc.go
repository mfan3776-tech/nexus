// Package workflow persists Workflow definitions, runs, node attempts, events, and artifacts.
//
// L2 | 父级: internal/storage（L1 见 AGENTS.md）
//
// 成员清单：
//   - repository.go / repository_run.go / repository_node_run.go：定义、运行、durable execution snapshot、CAS transition、owner-scoped task callback 与 accepted dispatch settlement 原子 linearization、不可变启动恢复 cursor、fixed-watermark 事件 cursor、child run 复用与节点尝试查询。
//   - repository_dispatch.go：owner-scoped outbound dispatch identity、immutable internal request envelope、lease/fencing claim、外部 acceptance/outcome truth、节点最新 dispatch hydration 与进程级安全 reclaim 扫描。
//   - model_workflow.go / codec.go / scan.go：存储模型、event window、dispatch request/claim/recovery contracts、versioned snapshot JSON 编解码与行扫描。
//
// [PROTOCOL]: 变更时更新此头部，然后检查父级入口 doc.go（L2）
package workflow
