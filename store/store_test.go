package store

import (
	"fmt"
	"sync"
	"testing"
)

func TestSetThenGet(t *testing.T) {
	s := NewStore()
	s.Set("name", "sean")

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
	s.Set("name", "sean")
	s.Set("name", "shohan")

	got, ok := s.Get("name")
	if !ok || got != "shohan" {
		t.Fatalf(`Get("name") = %q, %v; want "shohan", true`, got, ok)
	}
}

func TestEmptyKeys(t *testing.T) {
	s := NewStore()
	s.Set("k", "")

	got, ok := s.Get("k")
	if !ok || got != "" {
		t.Fatalf(`Get("k") = %q, %v; want "", true`, got, ok)
	}
}

func TestSetSeparateKeys(t *testing.T) {
	s := NewStore()
	s.Set("a", "val1")
	s.Set("b", "val2")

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
			s.Set(key, "v")
			s.Get(key)
		})
	}
	wg.Wait()

	for i := range 100 {
		key := fmt.Sprintf("key%d", i)
		if got, ok := s.Get(key); got != "v" || !ok {
			t.Fatalf(`Get(key%d) = %q, %v; want "v", true`, i, got, ok)
		}
	}
}
