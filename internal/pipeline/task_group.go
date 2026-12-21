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
	if g.markStopped() {
		go func() {
			g.wg.Wait()
			close(g.done)
		}()
	}
}

func (g *TaskGroup) Drain() {
	if g.markStopped() {
		g.wg.Wait()
		close(g.done)
	} else {
		<-g.done
	}
	g.cancel()
}

func (g *TaskGroup) markStopped() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.stopped {
		return false
	}
	g.stopped = true
	return true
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
