package store

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// Every kind of change keeps used equal to a recount, and removing
// everything brings it back to 0. Expected sizes are worked out by hand from
// the formula (EntryOverhead + key + value, ItemOverhead per list item) so a
// change to the estimate shows up here.
func TestMemoryAccounting(t *testing.T) {
	current := time.UnixMilli(1_000_000)
	s := NewStoreWithClock(func() time.Time { return current })

	steps := []struct {
		name string
		do   func()
		want int64
	}{
		{"set", func() { s.Set("s", "hello", Expiry{}) }, 70},            // 64+1+5
		{"overwrite smaller", func() { s.Set("s", "hi", Expiry{}) }, 67}, // 64+1+2
		{"overwrite bigger", func() { s.Set("s", strings.Repeat("x", 100), Expiry{}) }, 165},
		{"incr new key", func() { s.IncrBy("n", 10) }, 165 + 67},                         // "10"
		{"incr grows value", func() { s.IncrBy("n", 90) }, 165 + 68},                     // "100"
		{"push new list", func() { s.Push("l", []string{"a", "bb"}, false) }, 233 + 100}, // 64+1 + 17+18
		{"push existing list", func() { s.Push("l", []string{"ccc"}, true) }, 333 + 19},
		{"pop", func() { s.Pop("l", true) }, 333},
		{"set with ttl", func() { s.Set("t", "v", Expiry{TTL: time.Second}) }, 333 + 66},
		{"lazy expire", func() { current = current.Add(2 * time.Second); s.Get("t") }, 333},
		{"set with ttl again", func() { s.Set("u", "v", Expiry{TTL: time.Second}) }, 333 + 66},
		{"background expire", func() { current = current.Add(2 * time.Second); s.deleteExpired() }, 333},
		{"set replaces list", func() { s.Set("l", "str", Expiry{}) }, 233 + 68},
		{"push then pop to empty", func() { s.Push("p", []string{"x"}, true); s.Pop("p", false) }, 301},
		{"failed push (wrong type) changes nothing", func() { s.Push("s", []string{"x"}, true) }, 301},
		{"remove string", func() { s.Remove("s") }, 136},
		{"remove counter", func() { s.Remove("n") }, 68},
		{"remove last", func() { s.Remove("l") }, 0},
	}

	for _, step := range steps {
		step.do()
		assertConsistent(t, s)
		if used, _, _, _ := s.MemoryInfo(); used != step.want {
			t.Fatalf("after %s: used = %d; want %d", step.name, used, step.want)
		}
	}
}

// lruStore has keys a, b, c written 1ms apart, then a read again, so the
// least recently used key is b. Limit 200 fits exactly three 66-byte keys.
// Flush empties data, expires, and the memory estimate but keeps evicted_keys.
func TestFlush(t *testing.T) {
	s := NewStore()
	s.SetMaxMemory(1000, AllKeysLRU)
	s.Set("a", strings.Repeat("x", 600), Expiry{TTL: time.Hour})
	s.Push("l", []string{"1", "2"}, false)
	s.Evict(500)
	_, _, _, evicted := s.MemoryInfo()

	s.Flush()
	assertConsistent(t, s)
	if n := s.DBSize(); n != 0 {
		t.Fatalf("DBSize = %d after Flush; want 0", n)
	}
	if used, _, _, ev := s.MemoryInfo(); used != 0 || ev != evicted {
		t.Fatalf("used = %d, evicted = %d after Flush; want 0, %d", used, ev, evicted)
	}
	s.Set("b", "v", Expiry{})
	assertConsistent(t, s)
}

func lruStore(t *testing.T, policy Policy) (s *Store, tick func()) {
	t.Helper()
	current := time.UnixMilli(1_000_000)
	s = NewStoreWithClock(func() time.Time { return current })
	s.SetMaxMemory(200, policy)
	tick = func() { current = current.Add(time.Millisecond) }

	for _, k := range []string{"a", "b", "c"} {
		tick()
		s.Set(k, "v", Expiry{})
	}
	tick()
	mustGet(t, s, "a")
	return s, tick
}

func TestEvictLeastRecentlyUsed(t *testing.T) {
	s, tick := lruStore(t, AllKeysLRU)

	// EXISTS and TTL must not count as uses.
	tick()
	s.Exists("b")
	s.TTL("b")

	evicted, err := s.Evict(66)
	if err != nil || !slices.Equal(evicted, []string{"b"}) {
		t.Fatalf("Evict = %q, %v; want [b], nil", evicted, err)
	}

	tick()
	s.Set("d", "v", Expiry{})
	evicted, err = s.Evict(66)
	if err != nil || !slices.Equal(evicted, []string{"c"}) {
		t.Fatalf("second Evict = %q, %v; want [c], nil", evicted, err)
	}

	if _, _, _, n := s.MemoryInfo(); n != 2 {
		t.Errorf("evicted_keys = %d; want 2", n)
	}
	assertConsistent(t, s)
}

// Reads that only hold RLock (GET) and ones that hold Lock (LRANGE, LLEN)
// both count as uses.
func TestEvictCountsListReads(t *testing.T) {
	current := time.UnixMilli(1_000_000)
	s := NewStoreWithClock(func() time.Time { return current })
	s.SetMaxMemory(1000, AllKeysLRU)
	tick := func() { current = current.Add(time.Millisecond) }

	for _, k := range []string{"l1", "l2", "l3"} {
		tick()
		s.Push(k, []string{"x"}, false)
	}
	tick()
	s.Range("l1", 0, -1)
	tick()
	s.Len("l2")

	// Each list is 64+2+17 = 83 bytes; asking for 1000-83*3+1 frees one key.
	evicted, err := s.Evict(1000 - 3*83 + 1)
	if err != nil || !slices.Equal(evicted, []string{"l3"}) {
		t.Fatalf("Evict = %q, %v; want [l3], nil", evicted, err)
	}
}

func TestEvictNoEviction(t *testing.T) {
	s, _ := lruStore(t, NoEviction)

	if _, err := s.Evict(2); err != nil { // 198 + 2 fits exactly
		t.Fatalf("Evict(2) = %v; want nil", err)
	}
	evicted, err := s.Evict(66)
	if !errors.Is(err, ErrOOM) || evicted != nil {
		t.Fatalf("Evict(66) = %q, %v; want nil, ErrOOM", evicted, err)
	}
	if n := s.DBSize(); n != 3 {
		t.Fatalf("DBSize = %d; want 3 (noeviction must not delete)", n)
	}
}

// A write bigger than the whole limit can't fit however much is evicted, so
// nothing is evicted for it.
func TestEvictTooBigForLimit(t *testing.T) {
	s, _ := lruStore(t, AllKeysLRU)

	evicted, err := s.Evict(201)
	if !errors.Is(err, ErrOOM) || evicted != nil {
		t.Fatalf("Evict(201) = %q, %v; want nil, ErrOOM", evicted, err)
	}
	if n := s.DBSize(); n != 3 {
		t.Fatalf("DBSize = %d; want 3", n)
	}
}

func TestUnlimitedNeverEvictsOrTouches(t *testing.T) {
	s := NewStore()
	s.Set("k", "v", Expiry{})
	mustGet(t, s, "k")

	if evicted, err := s.Evict(1 << 40); evicted != nil || err != nil {
		t.Fatalf("Evict = %q, %v; want nil, nil", evicted, err)
	}
	if at := s.data["k"].lastAccess.Load(); at != 0 {
		t.Fatalf("lastAccess = %d; want 0 (no tracking without a limit)", at)
	}
}

func TestParsePolicy(t *testing.T) {
	tests := []struct {
		in      string
		want    Policy
		wantErr bool
	}{
		{"noeviction", NoEviction, false},
		{"allkeys-lru", AllKeysLRU, false},
		{"ALLKEYS-LRU", AllKeysLRU, false},
		{"volatile-lru", 0, true},
		{"", 0, true},
	}
	for _, tt := range tests {
		got, err := ParsePolicy(tt.in)
		if (err != nil) != tt.wantErr || got != tt.want {
			t.Errorf("ParsePolicy(%q) = %v, %v; want %v, err=%v", tt.in, got, err, tt.want, tt.wantErr)
		}
		if err == nil && got.String() != strings.ToLower(tt.in) {
			t.Errorf("String() = %q; want %q", got.String(), strings.ToLower(tt.in))
		}
	}
}

// Many goroutines read (updating access times under RLock), write, and evict
// at once. Run with -race; afterwards the total must still match a recount.
func TestConcurrentEviction(t *testing.T) {
	s := NewStore()
	s.SetMaxMemory(2000, AllKeysLRU)

	var wg sync.WaitGroup
	for g := range 50 {
		wg.Go(func() {
			r := rand.New(rand.NewPCG(uint64(g), 0))
			for range 200 {
				key := fmt.Sprintf("k%d", r.IntN(20))
				switch r.IntN(6) {
				case 0:
					s.Set(key, "value", Expiry{})
				case 1, 2:
					s.Get(key)
				case 3:
					s.Push("list"+key, []string{"a", "b"}, r.IntN(2) == 0)
				case 4:
					s.Pop("list"+key, r.IntN(2) == 0)
				case 5:
					s.Evict(100)
				}
			}
		})
	}
	wg.Wait()
	assertConsistent(t, s)
}

// Benchmarks for the cost of LRU tracking. "hot" is every goroutine reading
// one key, like redis-benchmark's default GET test.
func BenchmarkGetParallel(b *testing.B) {
	for _, limit := range []int64{0, 1 << 30} {
		b.Run(fmt.Sprintf("maxmemory=%d", limit), func(b *testing.B) {
			s := NewStore()
			s.SetMaxMemory(limit, AllKeysLRU)
			s.Set("hot", "value", Expiry{})
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					s.Get("hot")
				}
			})
		})
	}
}

func BenchmarkSet(b *testing.B) {
	keys := make([]string, 10_000)
	for i := range keys {
		keys[i] = fmt.Sprintf("key:%d", i)
	}
	for _, limit := range []int64{0, 1 << 30} {
		b.Run(fmt.Sprintf("maxmemory=%d", limit), func(b *testing.B) {
			s := NewStore()
			s.SetMaxMemory(limit, AllKeysLRU)
			i := 0
			for b.Loop() {
				s.Set(keys[i%len(keys)], "value", Expiry{})
				i++
			}
		})
	}
}

// BenchmarkSnapshot is the write pause of BGREWRITEAOF: writes wait for this copy.
func BenchmarkSnapshot(b *testing.B) {
	s := NewStore()
	for i := range 1_000_000 {
		s.Set("key:"+strconv.Itoa(i), "value", Expiry{})
	}
	for b.Loop() {
		s.Snapshot()
	}
}
