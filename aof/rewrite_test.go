package aof

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

// words returns every command in the AOF at path as plain strings.
func words(t *testing.T, path string) [][]string {
	t.Helper()
	var out [][]string
	for _, v := range loadAll(t, path) {
		w := make([]string, len(v.Array))
		for i, item := range v.Array {
			w[i] = item.Str
		}
		out = append(out, w)
	}
	return out
}

func mustAppend(t *testing.T, a *AOF, cmd ...string) int64 {
	t.Helper()
	pos, err := a.Append(cmd)
	if err != nil {
		t.Fatalf("Append: %v", err)
	}
	return pos
}

// snapshotOf returns a snapshot func that emits entries.
func snapshotOf(entries ...[]string) func(func([]string) error) error {
	return func(emit func([]string) error) error {
		for _, e := range entries {
			if err := emit(e); err != nil {
				return err
			}
		}
		return nil
	}
}

func assertNoTemp(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Stat(tempPath(path)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("temp file still exists (stat err = %v)", err)
	}
}

// The new file is the snapshot, then every Append made since BeginRewrite
// (during the snapshot and after it), then appends after the swap. An entry
// that was still pending at BeginRewrite is in the snapshot and must not be
// written a second time.
func TestRewriteReplacesFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.aof")
	a, err := Open(path, SyncNo)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	for range 100 {
		a.WaitDurable(mustAppend(t, a, "INCR", "n"))
	}
	mustAppend(t, a, "SET", "pending", "1") // never flushed before the rewrite
	before, _ := os.Stat(path)

	if err := a.BeginRewrite(); err != nil {
		t.Fatalf("BeginRewrite: %v", err)
	}
	mustAppend(t, a, "SET", "before-snapshot", "1")
	err = a.Rewrite(func(emit func([]string) error) error {
		mustAppend(t, a, "SET", "during", "1") // a client writing mid-rewrite
		return snapshotOf([]string{"SET", "n", "100"}, []string{"SET", "pending", "1"})(emit)
	})
	if err != nil {
		t.Fatalf("Rewrite: %v", err)
	}
	a.WaitDurable(mustAppend(t, a, "SET", "after", "1"))
	assertNoTemp(t, path)

	after, _ := os.Stat(path)
	if after.Size() >= before.Size() {
		t.Errorf("file is %d bytes after rewrite; was %d", after.Size(), before.Size())
	}
	if err := a.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	want := [][]string{
		{"SET", "n", "100"},
		{"SET", "pending", "1"},
		{"SET", "before-snapshot", "1"},
		{"SET", "during", "1"},
		{"SET", "after", "1"},
	}
	if got := words(t, path); !slices.EqualFunc(got, want, slices.Equal) {
		t.Fatalf("file holds %q; want %q", got, want)
	}
}

// After the swap, appends go to the new file and are synced under always.
func TestAppendAfterRewriteIsDurable(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.aof")
	a, err := Open(path, SyncAlways)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer a.Close()
	a.WaitDurable(mustAppend(t, a, "SET", "old", "1"))

	a.BeginRewrite()
	if err := a.Rewrite(snapshotOf([]string{"SET", "old", "1"})); err != nil {
		t.Fatalf("Rewrite: %v", err)
	}
	syncs := 0
	a.syncFn = func() error { syncs++; return a.file.Load().Sync() }

	if err := a.WaitDurable(mustAppend(t, a, "SET", "new", "2")); err != nil {
		t.Fatalf("WaitDurable: %v", err)
	}
	data, _ := os.ReadFile(path)
	if want := enc("SET", "old", "1") + enc("SET", "new", "2"); string(data) != want {
		t.Fatalf("file = %q; want %q", data, want)
	}
	if syncs != 1 {
		t.Fatalf("syncs = %d; want 1", syncs)
	}
}

func TestBeginRewriteTwice(t *testing.T) {
	a, err := Open(filepath.Join(t.TempDir(), "test.aof"), SyncNo)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer a.Close()

	if err := a.BeginRewrite(); err != nil {
		t.Fatalf("first BeginRewrite: %v", err)
	}
	if err := a.BeginRewrite(); !errors.Is(err, ErrRewriteInProgress) {
		t.Fatalf("second BeginRewrite = %v; want ErrRewriteInProgress", err)
	}
	if err := a.Rewrite(snapshotOf()); err != nil {
		t.Fatalf("Rewrite: %v", err)
	}
	if err := a.BeginRewrite(); err != nil {
		t.Fatalf("BeginRewrite after a finished rewrite: %v", err)
	}
}

// A rewrite that fails partway leaves the old file byte-for-byte as it was,
// keeps writes made meanwhile, removes the temp file, and allows a new rewrite.
func TestFailedRewriteKeepsOldFile(t *testing.T) {
	boom := errors.New("boom")
	tests := []struct {
		name     string
		snapshot func(func([]string) error) error
		hook     func() error
	}{
		{"snapshot fails", func(emit func([]string) error) error {
			emit([]string{"SET", "x", "1"})
			return boom
		}, nil},
		{"fails before rename", snapshotOf([]string{"SET", "x", "1"}), func() error { return boom }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "test.aof")
			a, err := Open(path, SyncNo)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			a.WaitDurable(mustAppend(t, a, "SET", "k", "v"))
			old, _ := os.ReadFile(path)

			a.beforeRename = tt.hook
			a.BeginRewrite()
			mustAppend(t, a, "SET", "during", "1")
			if err := a.Rewrite(tt.snapshot); !errors.Is(err, boom) {
				t.Fatalf("Rewrite = %v; want boom", err)
			}
			assertNoTemp(t, path)
			if now, _ := os.ReadFile(path); !bytes.Equal(now, old) {
				t.Fatalf("old file changed: %q; was %q", now, old)
			}
			if err := a.BeginRewrite(); err != nil {
				t.Fatalf("BeginRewrite after failure: %v", err)
			}
			if err := a.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			want := [][]string{{"SET", "k", "v"}, {"SET", "during", "1"}}
			if got := words(t, path); !slices.EqualFunc(got, want, slices.Equal) {
				t.Fatalf("file holds %q; want %q", got, want)
			}
		})
	}
}

func TestOpenRemovesLeftoverTemp(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.aof")
	appendAndClose(t, path, cmd("SET", "k", "v"))
	if err := os.WriteFile(tempPath(path), []byte("*1\r\n$3\r\nSE"), 0644); err != nil {
		t.Fatal(err)
	}

	got := loadAll(t, path) // Open happens here
	assertNoTemp(t, path)
	if len(got) != 1 {
		t.Fatalf("loaded %d commands; want 1", len(got))
	}
}

// Close during a rewrite wins: the rewrite gives up and the old file, with
// everything appended, is what's left.
func TestCloseDuringRewrite(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.aof")
	a, err := Open(path, SyncNo)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	mustAppend(t, a, "SET", "k", "v")

	reached, release := make(chan struct{}), make(chan struct{})
	a.beforeRename = func() error { close(reached); <-release; return nil }
	a.BeginRewrite()
	done := make(chan error)
	go func() { done <- a.Rewrite(snapshotOf([]string{"SET", "k", "v"})) }()

	<-reached
	mustAppend(t, a, "SET", "late", "1")
	if err := a.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	close(release)
	if err := <-done; !errors.Is(err, errClosed) {
		t.Fatalf("Rewrite = %v; want errClosed", err)
	}
	assertNoTemp(t, path)

	want := [][]string{{"SET", "k", "v"}, {"SET", "late", "1"}}
	if got := words(t, path); !slices.EqualFunc(got, want, slices.Equal) {
		t.Fatalf("file holds %q; want %q", got, want)
	}
}
