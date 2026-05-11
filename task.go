// Package bridge 提供纯内存的异步任务协调组件，用于 Producer 与 Consumer 之间的
// 任务分发与结果回传。
//
// Producer 提交任务后阻塞等待结果（通过 HTTP 长连接），Consumer 获取任务后断开连接、
// 本地处理、再通过新请求提交结果。
//
// 核心特性：
//   - 一个任务仅允许一个 Consumer 消费（CAS 保证）
//   - Producer 断开后任务立即失效
//   - 纯内存实现，无外部依赖（无 Redis、MQ、数据库）
//
// 状态流转：
//
//	正常:   Queued → Processing → Completed
//	取消:   Queued/Processing → Cancelled
//
// # Bridge 生命周期
//
// 使用完毕后必须调用 Bridge.Close() 释放资源。Close 后所有阻塞的 CreateAndWait 和
// Fetch 调用将返回 ErrClosed。
package bridge

import "sync/atomic"

// 任务状态常量
const (
	// StateQueued 任务已入队，等待 Consumer 获取
	StateQueued uint32 = iota // 0
	// StateProcessing 任务已被 Consumer 获取，正在处理
	StateProcessing // 1
	// StateCompleted 任务已完成，结果已写入 Waiter
	StateCompleted // 2
	// StateCancelled 任务已取消（Producer 断开或 Bridge 关闭）
	StateCancelled // 3
)

// Result 表示任务的处理结果。
type Result[R any] struct {
	Value R     // 处理结果值
	Err   error // 处理过程中的错误（Consumer 侧业务错误）
}

// Task 表示一个待处理/处理中的任务。
// T 为输入载荷类型，R 为输出结果类型。
type Task[T any, R any] struct {
	ID      string         // 任务唯一标识
	Payload T              // 输入载荷
	State   atomic.Uint32  // 当前状态（StateQueued/StateProcessing/StateCompleted/StateCancelled）
	Waiter  chan Result[R] // 结果等待通道，容量为 1
}

// IsCancelled 返回任务是否已被取消。
// Consumer 可在长耗时处理中定期调用此方法，提前终止已无意义的计算。
func (t *Task[T, R]) IsCancelled() bool {
	return t.State.Load() == StateCancelled
}
