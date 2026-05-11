package bridge

import (
	"context"
	"fmt"
	"runtime"
	"sync/atomic"
	"testing"
)

func BenchmarkCreateAndWait_Fetch_Complete(b *testing.B) {
	br := New[int, int](b.N)
	defer br.Close()

	var completed atomic.Int32
	stop := make(chan struct{})
	for i := 0; i < runtime.NumCPU(); i++ {
		go func() {
			for {
				select {
				case <-stop:
					return
				default:
					task, err := br.TryFetch(context.Background())
					if err != nil || task == nil {
						continue
					}
					br.Complete(task.ID, task.Payload*2, nil)
					completed.Add(1)
				}
			}
		}()
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, err := br.CreateAndWait(context.Background(), fmt.Sprintf("t-%d", i), i)
		if err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	close(stop)
}
