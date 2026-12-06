package store

import (
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"
)

// mustGet is Get for tests that expect a string or a missing key, never an error.
func mustGet(t *testing.T, s *Store, key string) (string, bool) {
	t.Helper()

	got, ok, err := s.Get(key)
	if err != nil {
		t.Fatalf("Get(%q): unexpected error: %v", key, err)
	}

	return got, ok
}

func TestSetThenGet(t *testing.T) {
	s := NewStore()
	s.Set("name", "sean", Expiry{})

	got, ok := mustGet(t, s, "name")
	if !ok || got != "sean" {
		t.Fatalf(`Get("name") = %q, %v; want "sean", true`, got, ok)
	}
}

func TestMissingKey(t *testing.T) {
	s := NewStore()

	got, ok := mustGet(t, s, "missing")
	if ok || got != "" {
		t.Fatalf(`Get("missing") = %q, %v; want "", false`, got, ok)
	}
}

func TestKeyOverwrite(t *testing.T) {
	s := NewStore()
	s.Set("name", "sean", Expiry{})
	s.Set("name", "shohan", Expiry{})

	got, ok := mustGet(t, s, "name")
	if !ok || got != "shohan" {
		t.Fatalf(`Get("name") = %q, %v; want "shohan", true`, got, ok)
	}
}

func TestEmptyKeys(t *testing.T) {
	s := NewStore()
	s.Set("k", "", Expiry{})

	got, ok := mustGet(t, s, "k")
	if !ok || got != "" {
		t.Fatalf(`Get("k") = %q, %v; want "", true`, got, ok)
	}
}

func TestSetSeparateKeys(t *testing.T) {
	s := NewStore()
	s.Set("a", "val1", Expiry{})
	s.Set("b", "val2", Expiry{})

	if got, ok := mustGet(t, s, "a"); got != "val1" || !ok {
		t.Fatalf(`Get("a") = %q, %v; want "val1", true`, got, ok)
	}

	if got, ok := mustGet(t, s, "b"); got != "val2" || !ok {
		t.Fatalf(`Get("b") = %q, %v; want "val2", true`, got, ok)
	}
}

func TestConcurrentAccess(t *testing.T) {
	s := NewStore()
	var wg sync.WaitGroup

	for i := range 100 {
		wg.Go(func() {
			key := fmt.Sprintf("key%d", i)
			s.Set(key, "v", Expiry{})
			s.Get(key)
		})
	}
	wg.Wait()

	for i := range 100 {
		key := fmt.Sprintf("key%d", i)
		if got, ok := mustGet(t, s, key); got != "v" || !ok {
			t.Errorf(`Get(key%d) = %q, %v; want "v", true`, i, got, ok)
		}
	}
}

func TestExpiredKey(t *testing.T) {
	current := time.Now()
	s := NewStoreWithClock(func() time.Time { return current })
	s.Set("temp", "v", Expiry{TTL: 10 * time.Millisecond})

	current = current.Add(11 * time.Millisecond)
	if got, ok := mustGet(t, s, "temp"); ok {
		t.Fatalf(`Get("temp") = %q, %v; want "", false`, got, ok)
	}
}

func TestNotYetExpired(t *testing.T) {
	s := NewStore()
	s.Set("temp", "v", Expiry{TTL: time.Hour})

	if got, ok := mustGet(t, s, "temp"); !ok || got != "v" {
		t.Fatalf(`Get("temp") = %q, %v; want "v", true`, got, ok)
	}
}

func TestSetClearsExpiry(t *testing.T) {
	current := time.Now()
	s := NewStoreWithClock(func() time.Time { return current })
	s.Set("k", "old", Expiry{TTL: 10 * time.Millisecond})
	s.Set("k", "new", Expiry{})

	current = current.Add(20 * time.Millisecond)
	if got, ok := mustGet(t, s, "k"); !ok || got != "new" {
		t.Fatalf(`Get("k") = %q, %v; want "new", true`, got, ok)
	}
}

func TestConcurrentExpiredGet(t *testing.T) {
	current := time.Now()
	s := NewStoreWithClock(func() time.Time { return current })
	s.Set("temp", "v", Expiry{TTL: time.Millisecond})

	current = current.Add(5 * time.Millisecond)

	var wg sync.WaitGroup
	for range 100 {
		wg.Go(func() {
			if _, ok, err := s.Get("temp"); ok || err != nil {
				t.Errorf("expired key returned")
			}
		})
	}
	wg.Wait()
}

func TestDeleteExpired(t *testing.T) {
	current := time.Now()
	s := NewStoreWithClock(func() time.Time { return current })
	s.Set("temp", "v", Expiry{TTL: 500 * time.Millisecond})

	s.deleteExpired()
	if got, ok := mustGet(t, s, "temp"); !ok || got != "v" {
		t.Fatalf(`Get("temp") = %q, %v; want "v", true`, got, ok)
	}

	current = current.Add(501 * time.Millisecond)
	s.deleteExpired()
	if _, ok := s.data["temp"]; ok {
		t.Fatal("expired key still in map after DeleteExpired")
	}
	assertConsistent(t, s)
}

func TestDeleteMultipleExpired(t *testing.T) {
	current := time.Now()
	s := NewStoreWithClock(func() time.Time { return current })

	for i := range 100 {
		s.Set(fmt.Sprintf("temp%d", i), "v", Expiry{TTL: 500 * time.Millisecond})
	}

	current = current.Add(501 * time.Millisecond)
	s.deleteExpired()
	for i := range 100 {
		if _, ok := s.data[fmt.Sprintf("temp%d", i)]; ok {
			t.Fatal("expired keys still in map after batch DeleteExpired")
		}
	}
	assertConsistent(t, s)
}

func TestDeleteNoExpiration(t *testing.T) {
	current := time.Now()
	s := NewStoreWithClock(func() time.Time { return current })
	s.Set("temp", "v", Expiry{})

	current = current.Add(500 * time.Hour)
	s.deleteExpired()
	if _, ok := s.data["temp"]; !ok {
		t.Fatal("key without TTL deleted from DeleteExpired")
	}
}

func assertConsistent(t *testing.T, s *Store) {
	t.Helper()
	s.lock.RLock()
	defer s.lock.RUnlock()

	for key := range s.expires {
		if _, ok := s.data[key]; !ok {
			t.Fatalf("key %q in expires but not in data", key)
		}
	}

	// The running total must equal a from-scratch recount.
	var total int64
	for key, e := range s.data {
		if want := sizeOf(key, e.value); e.size != want {
			t.Fatalf("key %q: size = %d; recomputed %d", key, e.size, want)
		}
		total += e.size
	}
	if s.used != total {
		t.Fatalf("used = %d; recomputed %d", s.used, total)
	}
}

func TestLazyDeleteCleansBothMaps(t *testing.T) {
	current := time.Now()
	s := NewStoreWithClock(func() time.Time { return current })
	s.Set("temp", "v", Expiry{TTL: 10 * time.Second})

	current = current.Add(11 * time.Second)
	s.Get("temp")

	if _, ok := s.expires["temp"]; ok {
		t.Fatal("expired key still in expires after lazy delete")
	}
	assertConsistent(t, s)
}

func TestRemove(t *testing.T) {
	s := NewStore()
	s.Set("temp", "v", Expiry{TTL: time.Hour})

	removedTrue := s.Remove("temp")
	if !removedTrue {
		t.Fatal("returned false for valid key")
	}

	removedFalse := s.Remove("missing")
	if removedFalse {
		t.Fatal("returned true for missing key")
	}

	if _, ok := mustGet(t, s, "temp"); ok {
		t.Fatal("removed key still readable")
	}
	if _, ok := s.expires["temp"]; ok {
		t.Fatal("removed key still in expires")
	}

	current := time.Now()
	s2 := NewStoreWithClock(func() time.Time { return current })
	s2.Set("old", "v", Expiry{TTL: time.Second})

	current = current.Add(2 * time.Second)
	if s2.Remove("old") {
		t.Fatal("returned true for expired key")
	}

	assertConsistent(t, s)
	assertConsistent(t, s2)
}

// A mix of short TTLs (expired), long TTLs (not expired), and no TTL.
func TestDeleteExpiredMixed(t *testing.T) {
	current := time.Now()
	s := NewStoreWithClock(func() time.Time { return current })

	for i := range 50 {
		s.Set(fmt.Sprintf("short%d", i), "v", Expiry{TTL: time.Second})
		s.Set(fmt.Sprintf("long%d", i), "v", Expiry{TTL: time.Hour})
		s.Set(fmt.Sprintf("forever%d", i), "v", Expiry{})
	}

	current = current.Add(2 * time.Second)
	s.deleteExpired()

	for i := range 50 {
		for _, prefix := range []string{"long", "forever"} {
			key := fmt.Sprintf("%s%d", prefix, i)
			if _, ok := s.data[key]; !ok {
				t.Fatalf("unexpired key %q was deleted", key)
			}
		}
	}
	assertConsistent(t, s)
}

func TestStartExpiry(t *testing.T) {
	s := NewStore()
	s.Set("temp", "v", Expiry{TTL: 50 * time.Millisecond})
	s.StartExpiry(10 * time.Millisecond)
	defer s.Close()

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		s.lock.RLock() // the goroutine is writing, so reads need the lock
		_, ok := s.data["temp"]
		s.lock.RUnlock()
		if !ok {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("background expiry never removed the key")
}

func TestCloseWithoutStart(t *testing.T) {
	s := NewStore()
	s.Close() // must not panic
}

func TestCloseTwice(t *testing.T) {
	s := NewStore()
	s.StartExpiry(time.Hour)
	s.Close()
	s.Close() // must not panic
}

func TestIncrBy(t *testing.T) {
	s := NewStore()

	if n, err := s.IncrBy("new", 1); err != nil || n != 1 {
		t.Fatalf("IncrBy(new key) = %d, %v; want 1, nil", n, err)
	}
	if n, err := s.IncrBy("new", -3); err != nil || n != -2 {
		t.Fatalf("IncrBy(-3) = %d, %v; want -2, nil", n, err)
	}
	if got, _ := mustGet(t, s, "new"); got != "-2" {
		t.Fatalf(`stored value = %q; want "-2"`, got)
	}
}

func TestIncrByNotInteger(t *testing.T) {
	s := NewStore()
	s.Set("k", "abc", Expiry{})

	if _, err := s.IncrBy("k", 1); !errors.Is(err, ErrNotInteger) {
		t.Fatalf("err = %v; want ErrNotInteger", err)
	}
	if got, _ := mustGet(t, s, "k"); got != "abc" {
		t.Fatalf("value changed to %q after failed IncrBy", got)
	}
}

func TestIncrByOverflow(t *testing.T) {
	s := NewStore()
	s.Set("max", strconv.FormatInt(math.MaxInt64, 10), Expiry{})
	s.Set("min", strconv.FormatInt(math.MinInt64, 10), Expiry{})

	if _, err := s.IncrBy("max", 1); !errors.Is(err, ErrOverflow) {
		t.Fatalf("MaxInt64+1: err = %v; want ErrOverflow", err)
	}
	if _, err := s.IncrBy("min", -1); !errors.Is(err, ErrOverflow) {
		t.Fatalf("MinInt64-1: err = %v; want ErrOverflow", err)
	}
}

func TestIncrByKeepsTTL(t *testing.T) {
	current := time.Now()
	s := NewStoreWithClock(func() time.Time { return current })
	s.Set("n", "5", Expiry{TTL: 10 * time.Second})
	s.IncrBy("n", 1)

	if rem, hasTTL, _ := s.TTL("n"); !hasTTL || rem != 10*time.Second {
		t.Fatalf("TTL after IncrBy = %v, %v; want 10s, true", rem, hasTTL)
	}
}

func TestConcurrentIncrBy(t *testing.T) {
	s := NewStore()
	var wg sync.WaitGroup
	for range 100 {
		wg.Go(func() { s.IncrBy("n", 1) })
	}
	wg.Wait()

	if got, _ := mustGet(t, s, "n"); got != "100" {
		t.Fatalf("after 100 concurrent increments got %q; want \"100\"", got)
	}
}

func TestTTL(t *testing.T) {
	current := time.Now()
	s := NewStoreWithClock(func() time.Time { return current })
	s.Set("forever", "v", Expiry{})
	s.Set("temp", "v", Expiry{TTL: 10 * time.Second})
	s.Set("gone", "v", Expiry{TTL: time.Second})
	current = current.Add(4 * time.Second)

	if _, _, exists := s.TTL("missing"); exists {
		t.Error("missing key reported as existing")
	}
	if _, hasTTL, exists := s.TTL("forever"); !exists || hasTTL {
		t.Errorf("forever: hasTTL=%v exists=%v; want false, true", hasTTL, exists)
	}
	if rem, hasTTL, exists := s.TTL("temp"); !exists || !hasTTL || rem != 6*time.Second {
		t.Errorf("temp: %v, %v, %v; want 6s, true, true", rem, hasTTL, exists)
	}
	if _, _, exists := s.TTL("gone"); exists {
		t.Error("expired key reported as existing")
	}
}

func rangeAll(t *testing.T, s *Store, key string) []string {
	t.Helper()
	got, err := s.Range(key, 0, -1)
	if err != nil {
		t.Fatalf("Range(%q, 0, -1): unexpected error: %v", key, err)
	}
	return got
}

func TestPushOrder(t *testing.T) {
	s := NewStore()

	if n, err := s.Push("left", []string{"a", "b", "c"}, true); err != nil || n != 3 {
		t.Fatalf("left Push = %d, %v; want 3, nil", n, err)
	}
	if got, want := rangeAll(t, s, "left"), []string{"c", "b", "a"}; !slices.Equal(got, want) {
		t.Errorf("after LPUSH a b c: %v; want %v", got, want)
	}

	if n, err := s.Push("right", []string{"a", "b", "c"}, false); err != nil || n != 3 {
		t.Fatalf("right Push = %d, %v; want 3, nil", n, err)
	}
	if got, want := rangeAll(t, s, "right"), []string{"a", "b", "c"}; !slices.Equal(got, want) {
		t.Errorf("after RPUSH a b c: %v; want %v", got, want)
	}
}

func TestPushExistingList(t *testing.T) {
	s := NewStore()
	s.Push("l", []string{"a", "b"}, false)
	s.Push("l", []string{"c"}, false)
	n, _ := s.Push("l", []string{"z"}, true)

	if n != 4 {
		t.Errorf("length = %d; want 4", n)
	}
	if got, want := rangeAll(t, s, "l"), []string{"z", "a", "b", "c"}; !slices.Equal(got, want) {
		t.Errorf("list = %v; want %v", got, want)
	}
}

func TestPushWrongType(t *testing.T) {
	s := NewStore()
	s.Set("s", "v", Expiry{})

	if _, err := s.Push("s", []string{"x"}, true); !errors.Is(err, ErrWrongType) {
		t.Fatalf("err = %v; want ErrWrongType", err)
	}
	if got, _ := mustGet(t, s, "s"); got != "v" {
		t.Errorf("string value changed to %q after failed Push", got)
	}
}

func TestPop(t *testing.T) {
	s := NewStore()
	s.Push("l", []string{"a", "b", "c"}, false)

	if got, ok, err := s.Pop("l", true); err != nil || !ok || got != "a" {
		t.Fatalf("left Pop = %q, %v, %v; want \"a\", true, nil", got, ok, err)
	}
	if got, ok, err := s.Pop("l", false); err != nil || !ok || got != "c" {
		t.Fatalf("right Pop = %q, %v, %v; want \"c\", true, nil", got, ok, err)
	}
	if got, ok, err := s.Pop("l", true); err != nil || !ok || got != "b" {
		t.Fatalf("last Pop = %q, %v, %v; want \"b\", true, nil", got, ok, err)
	}

	if s.Exists("l") {
		t.Error("key still exists after popping its last element")
	}
	if got, ok, err := s.Pop("l", true); err != nil || ok {
		t.Errorf("Pop on emptied key = %q, %v, %v; want \"\", false, nil", got, ok, err)
	}
	assertConsistent(t, s)
}

func TestPopMissingAndWrongType(t *testing.T) {
	s := NewStore()

	if _, ok, err := s.Pop("missing", true); ok || err != nil {
		t.Errorf("Pop(missing) = %v, %v; want false, nil", ok, err)
	}

	s.Set("s", "v", Expiry{})
	if _, _, err := s.Pop("s", true); !errors.Is(err, ErrWrongType) {
		t.Errorf("Pop(string key): err = %v; want ErrWrongType", err)
	}
}

func TestLen(t *testing.T) {
	s := NewStore()

	if n, err := s.Len("missing"); n != 0 || err != nil {
		t.Errorf("Len(missing) = %d, %v; want 0, nil", n, err)
	}

	s.Push("l", []string{"a", "b", "c"}, false)
	if n, err := s.Len("l"); n != 3 || err != nil {
		t.Errorf("Len(l) = %d, %v; want 3, nil", n, err)
	}

	s.Set("s", "v", Expiry{})
	if _, err := s.Len("s"); !errors.Is(err, ErrWrongType) {
		t.Errorf("Len(string key): err = %v; want ErrWrongType", err)
	}
}

func TestRange(t *testing.T) {
	s := NewStore()
	s.Push("l", []string{"a", "b", "c", "d", "e"}, false)

	tests := []struct {
		start, stop int
		want        []string
	}{
		{0, -1, []string{"a", "b", "c", "d", "e"}},
		{0, 0, []string{"a"}},
		{-1, -1, []string{"e"}},
		{-2, -1, []string{"d", "e"}},
		{1, 3, []string{"b", "c", "d"}},
		{3, 100, []string{"d", "e"}},
		{-100, 1, []string{"a", "b"}},
		{-100, 100, []string{"a", "b", "c", "d", "e"}},
		{2, 1, []string{}},
		{5, 10, []string{}},
		{-100, -50, []string{}},
	}

	for _, tt := range tests {
		t.Run(fmt.Sprintf("%d_%d", tt.start, tt.stop), func(t *testing.T) {
			got, err := s.Range("l", tt.start, tt.stop)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !slices.Equal(got, tt.want) {
				t.Errorf("Range(%d, %d) = %v; want %v", tt.start, tt.stop, got, tt.want)
			}
		})
	}
}

func TestRangeMissingAndWrongType(t *testing.T) {
	s := NewStore()

	if got, err := s.Range("missing", 0, -1); len(got) != 0 || err != nil {
		t.Errorf("Range(missing) = %v, %v; want empty, nil", got, err)
	}

	s.Set("s", "v", Expiry{})
	if _, err := s.Range("s", 0, -1); !errors.Is(err, ErrWrongType) {
		t.Errorf("Range(string key): err = %v; want ErrWrongType", err)
	}
}

func TestRangeReturnsCopy(t *testing.T) {
	s := NewStore()
	s.Push("l", []string{"a", "b"}, false)

	got := rangeAll(t, s, "l")
	got[0] = "changed"

	if after := rangeAll(t, s, "l"); after[0] != "a" {
		t.Errorf("stored list was modified through Range's result: %v", after)
	}
}

func TestSetReplacesList(t *testing.T) {
	s := NewStore()
	s.Push("k", []string{"a"}, false)
	s.Set("k", "v", Expiry{})

	if got, ok := mustGet(t, s, "k"); !ok || got != "v" {
		t.Errorf("Get after SET = %q, %v; want \"v\", true", got, ok)
	}
	if _, err := s.Len("k"); !errors.Is(err, ErrWrongType) {
		t.Errorf("Len after SET: err = %v; want ErrWrongType", err)
	}
}

func TestConcurrentPush(t *testing.T) {
	s := NewStore()
	var wg sync.WaitGroup
	for i := range 100 {
		wg.Go(func() {
			s.Push("l", []string{fmt.Sprint(i)}, i%2 == 0)
		})
	}
	wg.Wait()

	if n, err := s.Len("l"); n != 100 || err != nil {
		t.Fatalf("Len after 100 concurrent pushes = %d, %v; want 100, nil", n, err)
	}
}

func TestSetReturnsExpireAt(t *testing.T) {
	start := time.UnixMilli(1_000_000)
	s := NewStoreWithClock(func() time.Time { return start })

	if got := s.Set("a", "v", Expiry{}); !got.IsZero() {
		t.Errorf("no expiry: got %v; want zero time", got)
	}
	if got, want := s.Set("b", "v", Expiry{TTL: 10 * time.Second}), start.Add(10*time.Second); !got.Equal(want) {
		t.Errorf("TTL: got %v; want %v", got, want)
	}
	at := start.Add(time.Hour)
	if got := s.Set("c", "v", Expiry{At: at}); !got.Equal(at) {
		t.Errorf("At: got %v; want %v", got, at)
	}
}

func TestSetAtInPast(t *testing.T) {
	start := time.UnixMilli(1_000_000)
	s := NewStoreWithClock(func() time.Time { return start })
	s.Set("k", "v", Expiry{At: start.Add(-time.Second)})

	if _, ok := mustGet(t, s, "k"); ok {
		t.Error("key with a past expiry time is still readable")
	}
	assertConsistent(t, s)
}

func TestListMatchesSlice(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2)) // math/rand/v2; fixed seed so failures repeat
	l := &list{}
	var model []string

	for i := range 10_000 {
		v := strconv.Itoa(i)
		switch rng.IntN(4) {
		case 0:
			l.pushFront(v)
			model = append([]string{v}, model...)
		case 1:
			l.pushBack(v)
			model = append(model, v)
		case 2:
			if len(model) > 0 {
				if got := l.popFront(); got != model[0] {
					t.Fatalf("step %d: popFront = %q; want %q", i, got, model[0])
				}
				model = model[1:]
			}
		case 3:
			if len(model) > 0 {
				last := len(model) - 1
				if got := l.popBack(); got != model[last] {
					t.Fatalf("step %d: popBack = %q; want %q", i, got, model[last])
				}
				model = model[:last]
			}
		}

		if l.n != len(model) {
			t.Fatalf("step %d: n = %d; want %d", i, l.n, len(model))
		}
	}

	for i, want := range model {
		if got := l.buf[l.at(i)]; got != want {
			t.Fatalf("element %d = %q; want %q", i, got, want)
		}
	}
}
