package bridge

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestHappyPath(t *testing.T) {
	b := New[string, int](10)
	defer b.Close()

	var result int
	var waitErr error
	done := make(chan struct{})

	go func() {
		result, waitErr = b.CreateAndWait(context.Background(), "t1", "hello")
		close(done)
	}()

	task, err := b.Fetch(context.Background())
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if task.ID != "t1" || task.Payload != "hello" {
		t.Fatalf("unexpected task: id=%s payload=%s", task.ID, task.Payload)
	}

	if err := b.Complete("t1", 42, nil); err != nil {
		t.Fatalf("Complete: %v", err)
	}

	<-done
	if waitErr != nil {
		t.Fatalf("CreateAndWait error: %v", waitErr)
	}
	if result != 42 {
		t.Fatalf("expected result 42, got %d", result)
	}
}

func TestComplete_WithError(t *testing.T) {
	b := New[string, int](10)
	defer b.Close()

	var waitErr error
	done := make(chan struct{})

	go func() {
		_, waitErr = b.CreateAndWait(context.Background(), "t1", "payload")
		close(done)
	}()

	_, err := b.Fetch(context.Background())
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}

	if err := b.Complete("t1", 0, errors.New("something failed")); err != nil {
		t.Fatalf("Complete: %v", err)
	}

	<-done
	if waitErr == nil || waitErr.Error() != "something failed" {
		t.Fatalf("expected error from result, got: %v", waitErr)
	}
}

func TestDuplicateID(t *testing.T) {
	b := New[string, int](10)
	defer b.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() {
		b.CreateAndWait(ctx, "t1", "first")
	}()

	time.Sleep(10 * time.Millisecond)

	_, err := b.CreateAndWait(context.Background(), "t1", "second")
	if err == nil {
		t.Fatal("expected error for duplicate ID")
	}
}

func TestCreateAndWait_QueueFull(t *testing.T) {
	b := New[string, int](1)
	defer b.Close()

	ctx1, cancel1 := context.WithCancel(context.Background())
	defer cancel1()

	// 填满队列（容量 1），此 goroutine 阻塞在 Waiter
	go b.CreateAndWait(ctx1, "t1", "a")
	time.Sleep(10 * time.Millisecond)

	ctx2, cancel2 := context.WithCancel(context.Background())

	// 第二次入队应阻塞，ctx 取消后应返回错误而非死锁
	done := make(chan error, 1)
	go func() {
		_, err := b.CreateAndWait(ctx2, "t2", "b")
		done <- err
	}()

	time.Sleep(20 * time.Millisecond)
	cancel2()

	err := <-done
	if err == nil {
		t.Fatal("expected context cancelled error")
	}
}

func TestProducerCancel_BeforeFetch(t *testing.T) {
	b := New[string, int](10)
	defer b.Close()

	ctx, cancel := context.WithCancel(context.Background())

	go func() {
		time.Sleep(20 * time.Millisecond)
		cancel()
	}()

	go b.CreateAndWait(ctx, "t1", "payload")

	// Fetch 阻塞等待任务，但任务会被取消，Fetch 应通过 TryFetch 验证
	time.Sleep(30 * time.Millisecond)

	// 用 TryFetch 验证：任务已取消，应返回 nil
	task, err := b.TryFetch(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if task != nil {
		t.Fatalf("expected nil task (cancelled), got id=%s", task.ID)
	}
}

func TestProducerCancel_AfterFetch(t *testing.T) {
	b := New[string, int](10)
	defer b.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan struct{})
	go func() {
		b.CreateAndWait(ctx, "t1", "payload")
		close(done)
	}()

	_, err := b.Fetch(context.Background())
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}

	// Producer 在 Fetch 之后断开
	cancel()
	<-done

	// Consumer 尝试 Complete — 应失败（任务已被取消并删除）
	err = b.Complete("t1", 42, nil)
	if err == nil {
		t.Fatal("Complete should fail on cancelled task")
	}
	if !errors.Is(err, ErrTaskNotFound) {
		t.Fatalf("expected ErrTaskNotFound, got: %v", err)
	}
}

func TestProducerCancel_AfterComplete(t *testing.T) {
	b := New[string, int](10)
	defer b.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var result int
	var waitErr error
	done := make(chan struct{})
	go func() {
		result, waitErr = b.CreateAndWait(ctx, "t1", "payload")
		close(done)
	}()

	_, err := b.Fetch(context.Background())
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}

	// 先 Complete
	if err := b.Complete("t1", 99, nil); err != nil {
		t.Fatalf("Complete: %v", err)
	}

	// Complete 后再取消——结果应已就绪，优先返回结果
	cancel()
	<-done

	// CreateAndWait 应优先返回已就绪的结果
	if waitErr != nil {
		t.Fatalf("expected result to be delivered, got error: %v", waitErr)
	}
	if result != 99 {
		t.Fatalf("expected result 99, got %d", result)
	}
}

func TestFetch_SkipsCancelled(t *testing.T) {
	b := New[string, int](10)
	defer b.Close()

	// 提交 3 个任务，前 2 个取消
	for i := 0; i < 3; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		id := string(rune('a' + i))
		go func() {
			b.CreateAndWait(ctx, id, "payload")
			cancel()
		}()
		time.Sleep(5 * time.Millisecond)
		if i < 2 {
			cancel()
		}
		time.Sleep(5 * time.Millisecond)
	}

	// Fetch 阻塞等待，应跳过已取消的任务，仅返回有效的 'c'
	task, err := b.Fetch(context.Background())
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if task.ID != "c" {
		t.Fatalf("expected task 'c', got '%s'", task.ID)
	}
}

func TestFetch_BlocksUntilTask(t *testing.T) {
	b := New[string, int](10)
	defer b.Close()

	var task *Task[string, int]
	var fetchErr error
	done := make(chan struct{})

	// Fetch 在空队列上应阻塞
	go func() {
		task, fetchErr = b.Fetch(context.Background())
		close(done)
	}()

	time.Sleep(20 * time.Millisecond)

	// Fetch 应仍在阻塞
	select {
	case <-done:
		t.Fatal("Fetch should block when queue is empty")
	default:
	}

	// 入队一个任务
	go b.CreateAndWait(context.Background(), "t1", "payload")

	<-done
	if fetchErr != nil {
		t.Fatalf("Fetch error: %v", fetchErr)
	}
	if task == nil || task.ID != "t1" {
		t.Fatal("expected task 't1'")
	}
}

func TestBridgeClose_CreateAndWait(t *testing.T) {
	b := New[string, int](10)

	var waitErr error
	done := make(chan struct{})
	go func() {
		_, waitErr = b.CreateAndWait(context.Background(), "t1", "payload")
		close(done)
	}()

	time.Sleep(10 * time.Millisecond)
	b.Close()

	<-done
	if !errors.Is(waitErr, ErrClosed) {
		t.Fatalf("expected ErrClosed, got: %v", waitErr)
	}
}

func TestBridgeClose_Fetch(t *testing.T) {
	b := New[string, int](10)

	var fetchErr error
	done := make(chan struct{})
	go func() {
		_, fetchErr = b.Fetch(context.Background())
		close(done)
	}()

	time.Sleep(10 * time.Millisecond)
	b.Close()

	<-done
	if !errors.Is(fetchErr, ErrClosed) {
		t.Fatalf("expected ErrClosed, got: %v", fetchErr)
	}
}

func TestBridgeClose_Idempotent(t *testing.T) {
	b := New[string, int](10)

	// 多次 Close 不应 panic
	b.Close()
	b.Close()
	b.Close()
}

func TestTryFetch_EmptyQueue(t *testing.T) {
	b := New[string, int](10)
	defer b.Close()

	task, err := b.TryFetch(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if task != nil {
		t.Fatal("expected nil task on empty queue")
	}
}

func TestTryFetch_NonBlocking(t *testing.T) {
	b := New[string, int](10)
	defer b.Close()

	start := time.Now()
	task, err := b.TryFetch(context.Background())
	elapsed := time.Since(start)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if task != nil {
		t.Fatal("expected nil task on empty queue")
	}
	if elapsed > time.Millisecond {
		t.Fatalf("TryFetch took %v, expected < 1ms", elapsed)
	}
}

func TestTaskIsCancelled(t *testing.T) {
	b := New[string, int](10)
	defer b.Close()

	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan struct{})
	go func() {
		b.CreateAndWait(ctx, "t1", "payload")
		close(done)
	}()

	task, err := b.Fetch(context.Background())
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}

	// 获取后任务应处于 Processing，未取消
	if task.IsCancelled() {
		t.Fatal("task should not be cancelled after fetch")
	}

	// Producer 取消
	cancel()
	<-done

	// 任务应已取消
	if !task.IsCancelled() {
		t.Fatal("task should be cancelled after producer disconnect")
	}
}

func TestConcurrent_MultiProducerConsumer(t *testing.T) {
	const n = 50
	b := New[int, int](n)
	defer b.Close()

	var wg sync.WaitGroup
	var results atomic.Int32

	// Producers
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			id := fmt.Sprintf("task-%d", idx)
			val, err := b.CreateAndWait(context.Background(), id, idx)
			if err != nil {
				t.Errorf("CreateAndWait %d: %v", idx, err)
				return
			}
			if val != idx*10 {
				t.Errorf("producer %d: expected %d, got %d", idx, idx*10, val)
			}
			results.Add(1)
		}(i)
	}

	// Consumers（Fetch 阻塞等待任务）
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			task, err := b.Fetch(ctx)
			if err != nil {
				return
			}
			b.Complete(task.ID, task.Payload*10, nil)
		}()
	}

	wg.Wait()
	if int(results.Load()) != n {
		t.Fatalf("expected %d successful results, got %d", n, results.Load())
	}
}

func TestConcurrent_ExclusiveConsumer(t *testing.T) {
	b := New[string, int](1)
	defer b.Close()

	go func() {
		b.CreateAndWait(context.Background(), "t1", "payload")
	}()

	time.Sleep(10 * time.Millisecond)

	var fetchCount atomic.Int32
	const consumers = 10

	var wg sync.WaitGroup
	for i := 0; i < consumers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			defer cancel()
			task, err := b.Fetch(ctx)
			if err != nil {
				return
			}
			fetchCount.Add(1)
			b.Complete(task.ID, 0, nil)
		}()
	}

	wg.Wait()

	if fetchCount.Load() != 1 {
		t.Fatalf("expected exactly 1 consumer to get the task, got %d", fetchCount.Load())
	}
}

func TestTryFetch_ContextCancelled(t *testing.T) {
	b := New[string, int](10)
	defer b.Close()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := b.TryFetch(ctx)
	if err == nil {
		t.Fatal("expected error for cancelled context")
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got: %v", err)
	}
}

func TestTryFetch_BridgeClosed(t *testing.T) {
	b := New[string, int](10)
	b.Close()

	_, err := b.TryFetch(context.Background())
	if err == nil {
		t.Fatal("expected error for closed bridge")
	}
	if !errors.Is(err, ErrClosed) {
		t.Fatalf("expected ErrClosed, got: %v", err)
	}
}

func TestComplete_TaskNotFound(t *testing.T) {
	b := New[string, int](10)
	defer b.Close()

	err := b.Complete("nonexistent", 42, nil)
	if err == nil {
		t.Fatal("expected error for nonexistent task")
	}
	if !errors.Is(err, ErrTaskNotFound) {
		t.Fatalf("expected ErrTaskNotFound, got: %v", err)
	}
}

func TestComplete_NotProcessing(t *testing.T) {
	b := New[string, int](10)
	defer b.Close()

	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan struct{})
	go func() {
		b.CreateAndWait(ctx, "t1", "payload")
		close(done)
	}()

	// 任务入队后，取消 Producer（任务回到 Cancelled 状态）
	time.Sleep(10 * time.Millisecond)
	cancel()
	<-done

	err := b.Complete("t1", 42, nil)
	if err == nil {
		t.Fatal("expected error for cancelled task")
	}
	if !errors.Is(err, ErrTaskNotFound) {
		t.Fatalf("expected ErrTaskNotFound, got: %v", err)
	}
}

func TestCreateAndWait_BridgeClosedBeforeEnqueue(t *testing.T) {
	b := New[string, int](1)
	defer b.Close()

	// 填满队列
	ctx1, cancel1 := context.WithCancel(context.Background())
	defer cancel1()
	go b.CreateAndWait(ctx1, "blocker", "x")
	time.Sleep(10 * time.Millisecond)

	// 注册第二个任务（队列满，会阻塞在入队 select）
	done := make(chan error, 1)
	go func() {
		_, err := b.CreateAndWait(context.Background(), "t2", "y")
		done <- err
	}()
	time.Sleep(10 * time.Millisecond)

	// 关闭 Bridge → 入队 select 命中 <-b.done
	b.Close()
	err := <-done
	if !errors.Is(err, ErrClosed) {
		t.Fatalf("expected ErrClosed, got: %v", err)
	}
}

func TestTryFetch_SkipsDeletedTask(t *testing.T) {
	b := New[string, int](10)
	defer b.Close()

	ctx, cancel := context.WithCancel(context.Background())

	// 创建任务后立即取消，使其入队但被删除
	go func() {
		b.CreateAndWait(ctx, "t1", "payload")
	}()
	time.Sleep(10 * time.Millisecond)
	cancel()
	time.Sleep(10 * time.Millisecond)

	// TryFetch 应跳过已删除的任务，返回 (nil, nil)
	task, err := b.TryFetch(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if task != nil {
		t.Fatalf("expected nil task, got id=%s", task.ID)
	}
}
