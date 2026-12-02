package store

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestSetThenGet(t *testing.T) {
	s := NewStore()
	s.Set("name", "sean", 0)

	got, ok := s.Get("name")
	if !ok || got != "sean" {
		t.Fatalf(`Get("name") = %q, %v; want "sean", true`, got, ok)
	}
}

func TestMissingKey(t *testing.T) {
	s := NewStore()

	got, ok := s.Get("missing")
	if ok || got != "" {
		t.Fatalf(`Get("missing") = %q, %v; want "", false`, got, ok)
	}
}

func TestKeyOverwrite(t *testing.T) {
	s := NewStore()
	s.Set("name", "sean", 0)
	s.Set("name", "shohan", 0)

	got, ok := s.Get("name")
	if !ok || got != "shohan" {
		t.Fatalf(`Get("name") = %q, %v; want "shohan", true`, got, ok)
	}
}

func TestEmptyKeys(t *testing.T) {
	s := NewStore()
	s.Set("k", "", 0)

	got, ok := s.Get("k")
	if !ok || got != "" {
		t.Fatalf(`Get("k") = %q, %v; want "", true`, got, ok)
	}
}

func TestSetSeparateKeys(t *testing.T) {
	s := NewStore()
	s.Set("a", "val1", 0)
	s.Set("b", "val2", 0)

	if got, ok := s.Get("a"); got != "val1" || !ok {
		t.Fatalf(`Get("a") = %q, %v; want "val1", true`, got, ok)
	}

	if got, ok := s.Get("b"); got != "val2" || !ok {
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
		if got, ok := s.Get(key); got != "v" || !ok {
			t.Errorf(`Get(key%d) = %q, %v; want "v", true`, i, got, ok)
		}
	}
}

func TestExpiredKey(t *testing.T) {
	current := time.Now()
	s := NewStoreWithClock(func() time.Time { return current })
	s.Set("temp", "v", 10*time.Millisecond)

	current = current.Add(11 * time.Millisecond)
	if got, ok := s.Get("temp"); ok {
		t.Fatalf(`Get("temp") = %q, %v; want "", false`, got, ok)
	}
}

func TestNotYetExpired(t *testing.T) {
	s := NewStore()
	s.Set("temp", "v", time.Hour)

	if got, ok := s.Get("temp"); !ok || got != "v" {
		t.Fatalf(`Get("temp") = %q, %v; want "v", true`, got, ok)
	}
}

func TestSetClearsExpiry(t *testing.T) {
	current := time.Now()
	s := NewStoreWithClock(func() time.Time { return current })
	s.Set("k", "old", 10*time.Millisecond)
	s.Set("k", "new", 0)

	current = current.Add(20 * time.Millisecond)
	if got, ok := s.Get("k"); !ok || got != "new" {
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
			if _, ok := s.Get("temp"); ok {
				t.Errorf("expired key returned")
			}
		})
	}
	wg.Wait()
}
