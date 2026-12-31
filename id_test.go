package rdb

import (
	"regexp"
	"sort"
	"sync"
	"testing"
)

func TestNewID(t *testing.T) {
	form := regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)
	ids := make([]string, 5000)
	for i := range ids {
		ids[i] = NewID()
		if !form.MatchString(ids[i]) {
			t.Fatalf("%q is not a version 7 UUID", ids[i])
		}
	}
	if !sort.StringsAreSorted(ids) {
		t.Fatal("IDs made one after another must sort in that order")
	}
	for i := 1; i < len(ids); i++ {
		if ids[i] == ids[i-1] {
			t.Fatalf("duplicate ID %s", ids[i])
		}
	}
}

func TestNewIDConcurrent(t *testing.T) {
	const workers, each = 8, 2000
	out := make([][]string, workers)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < each; i++ {
				out[w] = append(out[w], NewID())
			}
		}()
	}
	wg.Wait()
	seen := map[string]bool{}
	for _, list := range out {
		for _, id := range list {
			if seen[id] {
				t.Fatalf("duplicate ID %s", id)
			}
			seen[id] = true
		}
	}
}

func BenchmarkNewID(b *testing.B) {
	for i := 0; i < b.N; i++ {
		NewID()
	}
}
