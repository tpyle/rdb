package hlc

import (
	"sync"
	"testing"
	"time"
)

func TestNowIsMonotonicWithFrozenWallClock(t *testing.T) {
	at := time.UnixMilli(1_000_000)
	c := New(func() time.Time { return at })
	prev := c.Now()
	for i := 0; i < 1000; i++ {
		ts := c.Now()
		if ts <= prev {
			t.Fatalf("timestamp %d not after %d", ts, prev)
		}
		prev = ts
	}
	if got := prev.Time(); !got.Equal(at) {
		t.Fatalf("wall part = %v, want %v", got, at)
	}
}

func TestNowFollowsWallClock(t *testing.T) {
	at := time.UnixMilli(5000)
	c := New(func() time.Time { return at })
	a := c.Now()
	at = at.Add(time.Second)
	b := c.Now()
	if b != FromTime(at) || b <= a {
		t.Fatalf("got %d, want %d", b, FromTime(at))
	}
}

func TestNowSurvivesWallClockGoingBack(t *testing.T) {
	at := time.UnixMilli(5000)
	c := New(func() time.Time { return at })
	a := c.Now()
	at = time.UnixMilli(1000)
	if b := c.Now(); b <= a {
		t.Fatalf("clock went back: %d then %d", a, b)
	}
}

func TestObserve(t *testing.T) {
	at := time.UnixMilli(5000)
	c := New(func() time.Time { return at })
	remote := FromTime(time.UnixMilli(9000)) + 7
	c.Observe(remote)
	if got := c.Now(); got != remote+1 {
		t.Fatalf("got %d, want %d", got, remote+1)
	}
	c.Observe(1) // older timestamps change nothing
	if got := c.Now(); got != remote+2 {
		t.Fatalf("got %d, want %d", got, remote+2)
	}
}

func TestAhead(t *testing.T) {
	at := time.UnixMilli(5000)
	c := New(func() time.Time { return at })
	if d := c.Ahead(FromTime(at.Add(3 * time.Second))); d != 3*time.Second {
		t.Fatalf("ahead = %v", d)
	}
	if d := c.Ahead(FromTime(at.Add(-time.Second))); d != -time.Second {
		t.Fatalf("ahead = %v", d)
	}
}

func TestFromTimeBeforeEpoch(t *testing.T) {
	if got := FromTime(time.UnixMilli(-5)); got != 0 {
		t.Fatalf("got %d", got)
	}
}

func TestNilNowUsesWallClock(t *testing.T) {
	c := New(nil)
	if d := time.Since(c.Now().Time()); d < 0 || d > time.Minute {
		t.Fatalf("timestamp is %v away from now", d)
	}
}

func TestConcurrentNowIsUnique(t *testing.T) {
	c := New(nil)
	const workers, each = 8, 2000
	out := make([][]Timestamp, workers)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < each; i++ {
				out[w] = append(out[w], c.Now())
			}
		}()
	}
	wg.Wait()
	seen := make(map[Timestamp]bool, workers*each)
	for _, list := range out {
		for _, ts := range list {
			if seen[ts] {
				t.Fatalf("duplicate timestamp %d", ts)
			}
			seen[ts] = true
		}
	}
}

func BenchmarkNow(b *testing.B) {
	c := New(nil)
	for i := 0; i < b.N; i++ {
		c.Now()
	}
}
