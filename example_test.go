package bridge_test

import (
	"context"
	"fmt"

	"github.com/forerunner-space/bridge"
)

func Example() {
	b := bridge.New[string, int](10)
	defer b.Close()

	// Consumer: 获取任务并提交结果
	go func() {
		task, err := b.Fetch(context.Background())
		if err != nil {
			return
		}
		fmt.Printf("processing task: %s\n", task.ID)
		b.Complete(task.ID, len(task.Payload), nil)
	}()

	// Producer: 创建任务并等待结果
	result, err := b.CreateAndWait(context.Background(), "task-1", "hello")
	if err != nil {
		fmt.Println("error:", err)
		return
	}
	fmt.Println("result:", result)
	// Output:
	// processing task: task-1
	// result: 5
}
