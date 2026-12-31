// Package hlc implements a hybrid logical clock.
//
// A timestamp combines wall clock milliseconds with a counter, so that
// timestamps issued by one clock always increase, stay close to real time,
// and move past any timestamp the clock has observed from another node.
package hlc

import (
	"sync"
	"time"
)

// counterBits is the number of low bits that hold the logical counter.
const counterBits = 16

// Timestamp is a hybrid logical timestamp: Unix milliseconds in the high 48
// bits and a counter in the low 16. Timestamps compare as plain integers.
type Timestamp uint64

// FromTime returns the smallest timestamp for the wall clock time t.
func FromTime(t time.Time) Timestamp {
	ms := t.UnixMilli()
	if ms < 0 {
		ms = 0
	}
	return Timestamp(uint64(ms) << counterBits)
}

// Time returns the wall clock part of ts.
func (ts Timestamp) Time() time.Time {
	return time.UnixMilli(int64(ts >> counterBits))
}

// Clock issues timestamps. It is safe for concurrent use.
type Clock struct {
	now  func() time.Time
	mu   sync.Mutex
	last Timestamp
}

// New returns a clock that reads wall time from now. A nil now means
// time.Now.
func New(now func() time.Time) *Clock {
	if now == nil {
		now = time.Now
	}
	return &Clock{now: now}
}

// Now returns a timestamp greater than every timestamp this clock has
// issued or observed.
func (c *Clock) Now() Timestamp {
	wall := FromTime(c.now())
	c.mu.Lock()
	defer c.mu.Unlock()
	if wall > c.last {
		c.last = wall
	} else {
		c.last++
	}
	return c.last
}

// Observe records a timestamp seen from another node, so that later calls
// to Now return something greater.
func (c *Clock) Observe(ts Timestamp) {
	c.mu.Lock()
	if ts > c.last {
		c.last = ts
	}
	c.mu.Unlock()
}

// Ahead reports how far the wall clock part of ts lies in the future of
// this clock's wall time. The result is zero or negative for timestamps in
// the past.
func (c *Clock) Ahead(ts Timestamp) time.Duration {
	return ts.Time().Sub(c.now())
}
