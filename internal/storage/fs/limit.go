package fs

import (
	"context"
	"io"

	"golang.org/x/time/rate"
)

const maxRateLimitBurst = 1024 * 1024

type ByteLimiter = rate.Limiter

func NewByteLimiter(bytesPerSecond int64) *ByteLimiter {
	if bytesPerSecond <= 0 {
		return nil
	}
	burst := int(min(bytesPerSecond, maxRateLimitBurst))
	return rate.NewLimiter(rate.Limit(bytesPerSecond), burst)
}

type RateLimitedReader struct {
	ctx     context.Context
	reader  io.Reader
	limiter *rate.Limiter
}

func NewRateLimitedReader(ctx context.Context, reader io.Reader, limiter *rate.Limiter) io.Reader {
	if limiter == nil {
		return reader
	}
	return &RateLimitedReader{
		ctx:     ctx,
		reader:  reader,
		limiter: limiter,
	}
}

func (r *RateLimitedReader) Read(p []byte) (int, error) {
	if burst := r.limiter.Burst(); burst > 0 && len(p) > burst {
		p = p[:burst]
	}
	n, err := r.reader.Read(p)
	if n > 0 {
		if waitErr := r.limiter.WaitN(r.ctx, n); waitErr != nil {
			return n, waitErr
		}
	}
	return n, err
}
