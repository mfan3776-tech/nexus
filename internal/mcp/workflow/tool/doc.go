// Package tool defines Workflow MCP tool metadata, schemas, registration, and execution.
//
// L2 | 父级: internal/mcp/workflow（L1 见 AGENTS.md）
//
// 成员清单：
//   - registry.go：工具注册表与查找。
//   - tools.go：Workflow 列表、启动、检查、恢复与控制工具。
//   - run_events.go：固定水位的 durable run event cursor 工具。
//   - recommend.go：模型可见的 Workflow 使用决策与候选匹配。
//
// [PROTOCOL]: 变更时更新此头部，然后检查父级入口 doc.go（L2）
package tool
