// Package roomchat 持久化内部 Room chat 请求的幂等接受凭据与启动租约。
//
// L2 | 父级: internal/storage（L1 见 AGENTS.md）
//
// 成员清单：
//   - model.go：admission、领取结果、状态和 fencing 转换输入。
//   - repository.go：幂等接受、启动领取以及带 fencing 的完成/失败写入。
//
// 暴露接口：NewRepository、Admit、GetByID、GetByKey、ClaimLaunch、MarkStarted、MarkFailed。
//
// [PROTOCOL]: 变更时更新此头部，然后检查父级入口 internal/storage/doc.go（L2）
package roomchat
