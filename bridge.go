package bridge

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

var (
	// ErrClosed 当 Bridge 已关闭时，CreateAndWait、Fetch 和 TryFetch 返回此错误。
	ErrClosed = errors.New("bridge closed")
	// ErrTaskNotFound 当任务不存在（已被取消或 Bridge 关闭）时，Complete 返回此错误。
	ErrTaskNotFound = errors.New("task not found")
	// ErrTaskNotProcessing 当任务不在 Processing 状态时，Complete 返回此错误。
	ErrTaskNotProcessing = errors.New("task not in processing state")
)

// Bridge 是异步任务协调的核心组件，管理任务的生命周期。
//
// T 为输入载荷类型，R 为输出结果类型。
//
// 使用示例：
//
//	b := taskbridge.New[MyPayload, MyResult](100)
//	defer b.Close()
type Bridge[T any, R any] struct {
	tasks     sync.Map      // map[string]*Task[T, R]，任务真实状态存储
	queue     chan string   // 待消费任务 ID 队列（仅存 ID，不存对象）
	done      chan struct{} // Close 信号通道
	closeOnce sync.Once     // 保证 Close 只执行一次
}

// New 创建一个 Bridge 实例。
// queueSize 为待消费队列的缓冲区大小，应大于业务峰值并发量。
// 已取消的任务 ID 仍会占用队列槽位（lazy invalidation），因此 queueSize 需预留余量。
func New[T any, R any](queueSize int) *Bridge[T, R] {
	return &Bridge[T, R]{
		queue: make(chan string, queueSize),
		done:  make(chan struct{}),
	}
}

// Close 关闭 Bridge。
// 所有阻塞中的 CreateAndWait 和 Fetch 将立即返回 ErrClosed。
// 此方法是幂等的，可安全多次调用。
func (b *Bridge[T, R]) Close() {
	b.closeOnce.Do(func() {
		close(b.done)
	})
}

// CreateAndWait 创建一个任务并阻塞等待 Consumer 的处理结果。
//
// 流程：创建 Task → 注册到 tasks → 入队 queue → 阻塞等待结果
//
// 当 ctx 被取消（Producer 断开）时，任务立即失效：
//   - 未消费任务不会再被 Fetch/TryFetch 获取
//   - 已完成的结果直接丢弃
//
// 返回错误的情况：
//   - 任务 ID 已存在：fmt.Errorf("task already exists: ...")
//   - ctx 取消：ctx.Err()
//   - Bridge 关闭：ErrClosed
func (b *Bridge[T, R]) CreateAndWait(ctx context.Context, id string, payload T) (R, error) {
	var zero R

	task := &Task[T, R]{
		ID:      id,
		Payload: payload,
		Waiter:  make(chan Result[R], 1),
	}
	task.State.Store(StateQueued)

	// 原子注册：防止重复 ID 静默覆盖
	if _, loaded := b.tasks.LoadOrStore(id, task); loaded {
		return zero, fmt.Errorf("task already exists: %s", id)
	}

	// 入队：三路 select 防止队列满时死锁
	select {
	case b.queue <- id:
	case <-ctx.Done():
		b.cancelAndDelete(task)
		return zero, ctx.Err()
	case <-b.done:
		b.cancelAndDelete(task)
		return zero, ErrClosed
	}

	// 优先检查结果是否已就绪，避免与 ctx.Done() 竞争导致丢失有效结果
	select {
	case result := <-task.Waiter:
		b.tasks.Delete(id)
		return result.Value, result.Err
	default:
	}

	// 等待结果或取消信号
	select {
	case result := <-task.Waiter:
		b.tasks.Delete(id)
		return result.Value, result.Err
	case <-ctx.Done():
		b.cancelAndDelete(task)
		return zero, ctx.Err()
	case <-b.done:
		b.cancelAndDelete(task)
		return zero, ErrClosed
	}
}

// Fetch 阻塞等待并获取一个待消费的任务。
//
// 通过 CAS（Queued → Processing）保证同一任务仅被一个 Consumer 获取。
// 已取消的任务 ID 会被跳过（lazy invalidation）。
// 无可用任务时阻塞，直到有任务入队、ctx 取消或 Bridge 关闭。
//
// 返回值语义：
//   - (task, nil)：成功获取任务
//   - (nil, ctx.Err())：ctx 已取消
//   - (nil, ErrClosed)：Bridge 已关闭
func (b *Bridge[T, R]) Fetch(ctx context.Context) (*Task[T, R], error) {
	for {
		select {
		case id := <-b.queue:
			if task, ok := b.tryFetchFromQueue(id); ok {
				return task, nil
			}
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-b.done:
			return nil, ErrClosed
		}
	}
}

// TryFetch 非阻塞获取一个待消费的任务。
//
// 通过 CAS（Queued → Processing）保证同一任务仅被一个 Consumer 获取。
// 已取消的任务 ID 会被跳过（lazy invalidation）。
// 无可用任务时立即返回，不阻塞。
//
// 返回值语义：
//   - (task, nil)：成功获取任务
//   - (nil, nil)：队列为空，无可用任务
//   - (nil, ctx.Err())：ctx 已取消
//   - (nil, ErrClosed)：Bridge 已关闭
func (b *Bridge[T, R]) TryFetch(ctx context.Context) (*Task[T, R], error) {
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-b.done:
			return nil, ErrClosed
		default:
		}

		select {
		case id := <-b.queue:
			if task, ok := b.tryFetchFromQueue(id); ok {
				return task, nil
			}
		default:
			return nil, nil
		}
	}
}

// tryFetchFromQueue 从队列中取到 ID 后校验有效性并尝试获取任务。
// 返回 (task, true) 表示成功获取，(nil, false) 表示应跳过（已取消/已被消费）。
func (b *Bridge[T, R]) tryFetchFromQueue(id string) (*Task[T, R], bool) {
	v, ok := b.tasks.Load(id)
	if !ok {
		return nil, false
	}
	task := v.(*Task[T, R])
	if !task.State.CompareAndSwap(StateQueued, StateProcessing) {
		return nil, false
	}
	return task, true
}

// Complete 提交任务的处理结果。
//
// 仅当任务处于 Processing 状态时才能提交（CAS: Processing → Completed）。
// 结果写入 Task.Waiter 通道后，阻塞中的 CreateAndWait 将被唤醒。
//
// 返回错误的情况：
//   - 任务不存在（已被取消或 Bridge 关闭）：ErrTaskNotFound
//   - 任务不在 Processing 状态：ErrTaskNotProcessing
func (b *Bridge[T, R]) Complete(id string, value R, err error) error {
	v, ok := b.tasks.Load(id)
	if !ok {
		return fmt.Errorf("%w: %s", ErrTaskNotFound, id)
	}
	task := v.(*Task[T, R])

	// CAS: 仅允许 Processing → Completed
	if !task.State.CompareAndSwap(StateProcessing, StateCompleted) {
		return fmt.Errorf("%w: %s (current: %d)", ErrTaskNotProcessing, id, task.State.Load())
	}

	// 写入结果：Waiter 容量为 1，且 CAS 保证了最多一次写入。
	// 使用 select+default 防御极端情况下 Producer 已取消、无人读取时不阻塞。
	select {
	case task.Waiter <- Result[R]{Value: value, Err: err}:
	default:
	}

	return nil
}

// cancelAndDelete 取消任务并从 tasks 中删除。
// 使用 CAS 保证仅在非终态（Queued/Processing）时才转换到 Cancelled，
// 不会覆盖已完成的 Completed 状态。
func (b *Bridge[T, R]) cancelAndDelete(task *Task[T, R]) {
	task.State.CompareAndSwap(StateQueued, StateCancelled)
	task.State.CompareAndSwap(StateProcessing, StateCancelled)
	b.tasks.Delete(task.ID)
}
