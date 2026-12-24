package cache

import (
	"slices"
	"sync"
	"testing"
	"time"
)

func TestLruCacheClearEvictsAllEntries(t *testing.T) {
	t.Parallel()
	var evicted []string
	c := New[string, int](WithEvict(func(key string, value int) {
		evicted = append(evicted, key)
	}))
	c.Store("a", 1)
	c.Store("b", 2)
	c.Store("c", 3)

	c.Clear()

	for _, key := range []string{"a", "b", "c"} {
		if c.Exist(key) {
			t.Fatalf("key %q still exists after Clear", key)
		}
		if _, ok := c.Load(key); ok {
			t.Fatalf("Load(%q) unexpectedly succeeded after Clear", key)
		}
	}
	if !slices.Equal(evicted, []string{"a", "b", "c"}) {
		t.Fatalf("evicted = %v, want [a b c]", evicted)
	}
}

func TestLruCacheConcurrentReadsAndWrites(t *testing.T) {
	t.Parallel()
	c := New[int, int](WithAge[int, int](60), WithUpdateAgeOnGet[int, int]())
	c.Store(1, 10)

	var wg sync.WaitGroup
	wg.Go(func() {
		for i := range 2000 {
			c.Store(1, i)
			c.StoreWithExpire(1, i+1, time.Now().Add(time.Minute))
		}
	})
	wg.Go(func() {
		for range 2000 {
			_, _ = c.Load(1)
			_, _, _ = c.LoadWithExpire(1)
		}
	})
	wg.Go(func() {
		for i := range 500 {
			c.LoadOrStore(2, func() int { return i })
			c.LoadOrStoreWithAge(3, 30, func() int { return i })
			if i%50 == 0 {
				c.Clear()
			}
		}
	})
	wg.Wait()
}

func TestLruCacheRetainsStaleAndPerEntryExpiry(t *testing.T) {
	t.Parallel()
	c := New[string, string](WithAge[string, string](1), WithStale[string, string](true))
	expiredAt := time.Now().Add(-10 * time.Second).Truncate(time.Second)
	c.StoreWithExpire("stale", "v1", expiredAt)

	v, exp, ok := c.LoadWithExpire("stale")
	if !ok || v != "v1" || !exp.Equal(expiredAt) {
		t.Fatalf("LoadWithExpire = (%q, %v, %v), want (v1, %v, true)", v, exp, ok, expiredAt)
	}
	v2, ok := c.Load("stale")
	if !ok || v2 != "v1" {
		t.Fatalf("Load(stale) = (%q, %v), want (v1, true)", v2, ok)
	}
}
