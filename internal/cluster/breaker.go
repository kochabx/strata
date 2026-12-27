package cluster

import (
	"cmp"
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kochabx/strata/internal/strata"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const defaultNodeCooldown = 15 * time.Second

// ErrNodeCoolingDown is returned while a recently unreachable node is skipped.
var ErrNodeCoolingDown = errors.New("node recently unreachable; skipped during cooldown")

func breakerKey(node strata.NodeLease) string { return node.MachineID + "/" + node.InstanceID }

type endpointProvider interface {
	breaker() *cooldownBreaker
	failureKey(strata.NodeLease) string
	nodeConnection(strata.NodeLease) (*grpc.ClientConn, error)
}

type cooldownBreaker struct {
	mu       sync.RWMutex
	count    atomic.Int32
	cooldown time.Duration
	now      func() time.Time
	failing  map[string]time.Time
}

func newCooldownBreaker(cooldown time.Duration) *cooldownBreaker {
	return &cooldownBreaker{now: time.Now, cooldown: cmp.Or(cooldown, defaultNodeCooldown), failing: make(map[string]time.Time)}
}

func (c *Client) failureKey(node strata.NodeLease) string {
	if provider, ok := c.nodes.(endpointProvider); ok {
		return provider.failureKey(node)
	}
	return breakerKey(node)
}

func (b *cooldownBreaker) coolingDown(key string) bool {
	if b.count.Load() == 0 {
		return false
	}
	b.mu.RLock()
	failed, ok := b.failing[key]
	if !ok {
		b.mu.RUnlock()
		return false
	}
	expired := b.now().Sub(failed) >= b.cooldown
	b.mu.RUnlock()
	if !expired {
		return true
	}
	b.mu.Lock()
	if cur, ok := b.failing[key]; ok && b.now().Sub(cur) >= b.cooldown {
		delete(b.failing, key)
		b.count.Store(int32(len(b.failing)))
	}
	b.mu.Unlock()
	return false
}

// recordFailure opens the breaker when the node itself is unreachable.
func (b *cooldownBreaker) recordFailure(failureKey string, err error, parentCtx, nodeCtx context.Context, tripOnTimeout bool) {
	unavailable := status.Code(err) == codes.Unavailable
	timedOut := tripOnTimeout && parentCtx.Err() == nil && errors.Is(nodeCtx.Err(), context.DeadlineExceeded)
	if !unavailable && !timedOut {
		return
	}
	b.mu.Lock()
	now := b.now()
	for key, failed := range b.failing {
		if now.Sub(failed) >= b.cooldown {
			delete(b.failing, key)
		}
	}
	b.failing[failureKey] = now
	b.count.Store(int32(len(b.failing)))
	b.mu.Unlock()
}
