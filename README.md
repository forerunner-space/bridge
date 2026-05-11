# bridge

A zero-dependency, in-memory async task coordination library for Go producers and consumers.

One task, one consumer — guaranteed by CAS-based state machine. Pure in-memory, no Redis/MQ/DB required.

## Install

```bash
go get github.com/forerunner-space/bridge
```

## Quick Start

```go
package main

import (
    "context"
    "fmt"

    "github.com/forerunner-space/bridge"
)

func main() {
    b := bridge.New[string, int](100)
    defer b.Close()

    // Consumer: fetch and complete tasks
    go func() {
        for {
            task, err := b.Fetch(context.Background())
            if err != nil {
                return
            }
            b.Complete(task.ID, len(task.Payload), nil)
        }
    }()

    // Producer: create task and wait for result
    result, err := b.CreateAndWait(context.Background(), "task-1", "hello")
    if err != nil {
        panic(err)
    }
    fmt.Println(result) // 5
}
```

## State Machine

```
Normal:  Queued ──→ Processing ──→ Completed
Cancel:  Queued ──→ Cancelled
         Processing ──→ Cancelled
```

## API

### `New[T, R](queueSize int) *Bridge[T, R]`

Creates a bridge instance. `queueSize` is the buffer size for pending tasks.

### `CreateAndWait(ctx, id, payload) (R, error)`

Producer API. Creates a task and blocks until the consumer submits a result. Returns on context cancellation or bridge close.

### `Fetch(ctx) (*Task[T, R], error)`

Consumer API. Blocking. Waits for a task, then CAS-guards `Queued → Processing` to ensure exclusive consumption.

### `TryFetch(ctx) (*Task[T, R], error)`

Non-blocking variant of `Fetch`. Returns `(nil, nil)` when no tasks are available.

### `Complete(id, value, err) error`

Consumer API. Submits the result. Only succeeds when the task is in `Processing` state.

### `Close()`

Shuts down the bridge. All blocked calls return `ErrClosed`. Idempotent.

## Errors

| Error | Meaning |
|---|---|
| `ErrClosed` | Bridge has been closed |
| `ErrTaskNotFound` | Task does not exist (cancelled or unknown ID) |
| `ErrTaskNotProcessing` | Task is not in Processing state |

## Features

- **Generic** — `New[PayloadType, ResultType](size)` with full type safety
- **Zero dependencies** — pure Go standard library
- **Exclusive consumption** — CAS guarantees one consumer per task
- **Context-aware** — producer disconnect cancels tasks automatically
- **Race-free** — passes `go test -race`
- **Non-blocking option** — `TryFetch` for poll-based consumers

## Development

```bash
go test ./... -race
go vet ./...
go test -bench . -benchmem ./...
```
