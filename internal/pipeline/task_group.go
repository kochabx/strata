package pipeline

import (
	"context"
	"sync"
)

type TaskGroup struct {
	ctx     context.Context
	cancel  context.CancelFunc
	wg      sync.WaitGroup
	mu      sync.Mutex
	stopped bool
	done    chan struct{}
	wait    sync.Once
}

func NewTaskGroup() *TaskGroup {
	ctx, cancel := context.WithCancel(context.Background())
	return &TaskGroup{
		ctx:    ctx,
		cancel: cancel,
		done:   make(chan struct{}),
	}
}

func (g *TaskGroup) Err() error { return g.ctx.Err() }

func (g *TaskGroup) Start() (func(), bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.stopped {
		return nil, false
	}
	g.wg.Add(1)
	return g.wg.Done, true
}

func (g *TaskGroup) Context(parent context.Context) (context.Context, context.CancelFunc) {
	return JoinContexts(parent, g.ctx)
}

func (g *TaskGroup) Shutdown() {
	g.cancel()
	g.stop()
}

func (g *TaskGroup) Drain() {
	g.stop()
	g.Wait()
}

func (g *TaskGroup) stop() {
	g.mu.Lock()
	if g.stopped {
		g.mu.Unlock()
		return
	}
	g.stopped = true
	g.mu.Unlock()
	g.wait.Do(func() {
		go func() {
			g.wg.Wait()
			close(g.done)
		}()
	})
}

func (g *TaskGroup) Wait() {
	<-g.done
}

func (g *TaskGroup) WaitContext(ctx context.Context) error {
	select {
	case <-g.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func JoinContexts(parent context.Context, serviceCtx context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(parent)
	stop := context.AfterFunc(serviceCtx, cancel)
	return ctx, func() {
		stop()
		cancel()
	}
}
