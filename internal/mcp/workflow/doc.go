// Package workflow exposes the model-visible Workflow MCP server.
//
// L2 | 父级: internal/mcp（L1 见 AGENTS.md）
//
// 成员清单：
//   - server.go：MCP server 装配、请求分发与 Workflow 上下文绑定。
//
// [PROTOCOL]: 变更时更新此头部，然后检查父级入口 doc.go（L2）
package workflowmcp
