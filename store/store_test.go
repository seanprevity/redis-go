package store

import (
	"errors"
	"fmt"
	"math"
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
	s.Set("name", "sean", 0)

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
	s.Set("name", "sean", 0)
	s.Set("name", "shohan", 0)

	got, ok := mustGet(t, s, "name")
	if !ok || got != "shohan" {
		t.Fatalf(`Get("name") = %q, %v; want "shohan", true`, got, ok)
	}
}

func TestEmptyKeys(t *testing.T) {
	s := NewStore()
	s.Set("k", "", 0)

	got, ok := mustGet(t, s, "k")
	if !ok || got != "" {
		t.Fatalf(`Get("k") = %q, %v; want "", true`, got, ok)
	}
}

func TestSetSeparateKeys(t *testing.T) {
	s := NewStore()
	s.Set("a", "val1", 0)
	s.Set("b", "val2", 0)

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
			s.Set(key, "v", 0)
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
	s.Set("temp", "v", 10*time.Millisecond)

	current = current.Add(11 * time.Millisecond)
	if got, ok := mustGet(t, s, "temp"); ok {
		t.Fatalf(`Get("temp") = %q, %v; want "", false`, got, ok)
	}
}

func TestNotYetExpired(t *testing.T) {
	s := NewStore()
	s.Set("temp", "v", time.Hour)

	if got, ok := mustGet(t, s, "temp"); !ok || got != "v" {
		t.Fatalf(`Get("temp") = %q, %v; want "v", true`, got, ok)
	}
}

func TestSetClearsExpiry(t *testing.T) {
	current := time.Now()
	s := NewStoreWithClock(func() time.Time { return current })
	s.Set("k", "old", 10*time.Millisecond)
	s.Set("k", "new", 0)

	current = current.Add(20 * time.Millisecond)
	if got, ok := mustGet(t, s, "k"); !ok || got != "new" {
		t.Fatalf(`Get("k") = %q, %v; want "new", true`, got, ok)
	}
}

func TestConcurrentExpiredGet(t *testing.T) {
	current := time.Now()
	s := NewStoreWithClock(func() time.Time { return current })
	s.Set("temp", "v", time.Millisecond)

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
	s.Set("temp", "v", 500*time.Millisecond)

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
		s.Set(fmt.Sprintf("temp%d", i), "v", 500*time.Millisecond)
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
	s.Set("temp", "v", 0)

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
}

func TestLazyDeleteCleansBothMaps(t *testing.T) {
	current := time.Now()
	s := NewStoreWithClock(func() time.Time { return current })
	s.Set("temp", "v", 10*time.Second)

	current = current.Add(11 * time.Second)
	s.Get("temp")

	if _, ok := s.expires["temp"]; ok {
		t.Fatal("expired key still in expires after lazy delete")
	}
	assertConsistent(t, s)
}

func TestRemove(t *testing.T) {
	s := NewStore()
	s.Set("temp", "v", time.Hour)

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
	s2.Set("old", "v", time.Second)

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
		s.Set(fmt.Sprintf("short%d", i), "v", time.Second)
		s.Set(fmt.Sprintf("long%d", i), "v", time.Hour)
		s.Set(fmt.Sprintf("forever%d", i), "v", 0)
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
	s.Set("temp", "v", 50*time.Millisecond)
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
	s.Set("k", "abc", 0)

	if _, err := s.IncrBy("k", 1); !errors.Is(err, ErrNotInteger) {
		t.Fatalf("err = %v; want ErrNotInteger", err)
	}
	if got, _ := mustGet(t, s, "k"); got != "abc" {
		t.Fatalf("value changed to %q after failed IncrBy", got)
	}
}

func TestIncrByOverflow(t *testing.T) {
	s := NewStore()
	s.Set("max", strconv.FormatInt(math.MaxInt64, 10), 0)
	s.Set("min", strconv.FormatInt(math.MinInt64, 10), 0)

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
	s.Set("n", "5", 10*time.Second)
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
	s.Set("forever", "v", 0)
	s.Set("temp", "v", 10*time.Second)
	s.Set("gone", "v", time.Second)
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

func TestWrongType(t *testing.T) {
	s := NewStore()
	s.data["l"] = []string{"a"} // stand-in for a list until the list type exists

	if _, _, err := s.Get("l"); !errors.Is(err, ErrWrongType) {
		t.Errorf("Get: err = %v; want ErrWrongType", err)
	}
	if _, err := s.IncrBy("l", 1); !errors.Is(err, ErrWrongType) {
		t.Errorf("IncrBy: err = %v; want ErrWrongType", err)
	}
	if !s.Exists("l") {
		t.Error("Exists returned false for a non-string key")
	}
}
