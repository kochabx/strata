package cluster

import (
	"cmp"
	"context"
	"errors"
	"sync"
	"time"

	"github.com/kochabx/strata/internal/strata"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const defaultNodeCooldown = 15 * time.Second

// ErrNodeCoolingDown is returned while a recently unreachable node is skipped.
var ErrNodeCoolingDown = errors.New("node recently unreachable; skipped during cooldown")

func breakerKey(node strata.NodeLease) string { return node.MachineID + "/" + node.InstanceID }

type cooldownBreaker struct {
	mu       sync.Mutex
	cooldown time.Duration
	now      func() time.Time
	failing  map[string]time.Time
}

func newCooldownBreaker(cooldown time.Duration) *cooldownBreaker {
	return &cooldownBreaker{now: time.Now, cooldown: cmp.Or(cooldown, defaultNodeCooldown), failing: make(map[string]time.Time)}
}

func (c *Client) failureKey(node strata.NodeLease) string {
	if _, ok := c.nodes.(*EndpointDiscovery); ok {
		return node.AdvertiseURL
	}
	return breakerKey(node)
}

func (b *cooldownBreaker) coolingDown(key string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	failed, ok := b.failing[key]
	if !ok {
		return false
	}
	if b.now().Sub(failed) >= b.cooldown {
		delete(b.failing, key)
		return false
	}
	return true
}

// recordFailure opens the breaker when the node itself is unreachable.
func (b *cooldownBreaker) recordFailure(failureKey string, err error, parentCtx, nodeCtx context.Context) {
	if status.Code(err) != codes.Unavailable && !(parentCtx.Err() == nil && errors.Is(nodeCtx.Err(), context.DeadlineExceeded)) {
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
	b.mu.Unlock()
}
