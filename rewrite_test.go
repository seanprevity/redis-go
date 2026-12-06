package main

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seanprevity/redis-go/aof"
	"github.com/seanprevity/redis-go/store"
)

const rewriteStarted = "+Background append only file rewriting started\r\n"

// dataset is a store's full contents in a comparable form: every key, value,
// list order, and TTL as an absolute unix-ms time.
func dataset(s *store.Store) []string {
	var out []string
	for _, r := range s.Snapshot() {
		exp := int64(0)
		if !r.ExpireAt.IsZero() {
			exp = r.ExpireAt.UnixMilli()
		}
		if r.List != nil {
			out = append(out, fmt.Sprintf("%q list %q exp=%d", r.Key, r.List, exp))
		} else {
			out = append(out, fmt.Sprintf("%q string %q exp=%d", r.Key, r.Str, exp))
		}
	}
	slices.Sort(out)
	return out
}

// replayWithClock loads the AOF at path into a new store using now.
func replayWithClock(t *testing.T, path string, now func() time.Time) *store.Store {
	t.Helper()
	l, err := aof.Open(path, aof.SyncNo)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer l.Close()
	s := store.NewStoreWithClock(now)
	if err := newTestServer(s).replay(l); err != nil {
		t.Fatalf("Load: %v", err)
	}
	return s
}

func fileSize(t *testing.T, path string) int64 {
	t.Helper()
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return fi.Size()
}

// After a rewrite the file is smaller, has no expired keys, splits long
// lists into chunks, and replays to exactly the same data, including writes
// made after the rewrite.
func TestRewriteCompactsAndRebuildsData(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.aof")
	log, err := aof.Open(path, aof.SyncNo)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	current := time.UnixMilli(1_000_000_000)
	clock := func() time.Time { return current }
	s := store.NewStoreWithClock(clock)
	srv := newServer(s, log)
	do := func(parts ...string) string { return run(srv, cmd(parts...)) }

	for range 1000 {
		do("INCR", "counter")
	}
	for i := range 200 {
		do("RPUSH", "long", strconv.Itoa(i)) // 200 items: 4 RPUSH chunks
		do("LPUSH", "long", "front"+strconv.Itoa(i))
	}
	for range 50 {
		do("LPOP", "long")
	}
	for i := range 100 {
		do("SET", "overwritten", strconv.Itoa(i))
	}
	do("SET", "ttl", "v", "EX", "100")
	do("SET", "expired", "v", "PX", "10")
	do("SET", "deleted", "v")
	do("DEL", "deleted")
	do("SET", "binary", "a\r\nb\x00c")
	run(srv, cmd("MULTI"), cmd("SET", "txn", "1"), cmd("INCR", "txn"), cmd("EXEC"))
	current = current.Add(time.Second) // "expired" is now expired but still in memory

	log.WaitDurable(1 << 62) // flush everything so the size is real
	before := fileSize(t, path)
	if got := do("BGREWRITEAOF"); got != rewriteStarted {
		t.Fatalf("BGREWRITEAOF = %q; want %q", got, rewriteStarted)
	}
	srv.rewrites.Wait()
	do("SET", "after", "1")
	do("INCR", "counter")
	if err := log.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	if after := fileSize(t, path); after >= before/10 {
		t.Errorf("file is %d bytes after rewrite; was %d", after, before)
	}
	for _, e := range loggedEntries(t, path) {
		if slices.Contains(e, "expired") || slices.Contains(e, "deleted") {
			t.Errorf("rewritten file contains %q", e)
		}
		if e[0] == "RPUSH" && len(e)-2 > rewriteChunk {
			t.Errorf("RPUSH with %d items; want at most %d", len(e)-2, rewriteChunk)
		}
	}

	got, want := dataset(replayWithClock(t, path, clock)), dataset(s)
	if !slices.Equal(got, want) {
		t.Fatalf("replayed data differs\n got: %q\nwant: %q", got, want)
	}
	if !slices.Contains(want, fmt.Sprintf("%q string %q exp=%d", "ttl", "v", int64(1_000_100_000))) {
		t.Errorf("ttl key missing or lost its absolute expiry: %q", want)
	}
}

// Clients keep writing while rewrites run back to back; nothing written in
// the middle of a rewrite may be lost.
func TestWritesDuringRewriteAreKept(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.aof")
	log, err := aof.Open(path, aof.SyncNo)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	s := store.NewStore()
	srv := newServer(s, log)

	// Enough data that each rewrite takes a while to write out.
	for i := range 20_000 {
		srv.handleCommand(&client{}, cmd("SET", "bulk"+strconv.Itoa(i), strings.Repeat("x", 50)), io.Discard)
	}

	// Writers run until every rewrite has finished, so they overlap all of them.
	const writers = 8
	var stop atomic.Bool
	var wg sync.WaitGroup
	for g := range writers {
		wg.Go(func() {
			cl := &client{}
			key := strconv.Itoa(g)
			for i := 0; !stop.Load(); i++ {
				srv.handleCommand(cl, cmd("INCR", "counter"+key), io.Discard)
				srv.handleCommand(cl, cmd("RPUSH", "list"+key, strconv.Itoa(i)), io.Discard)
				if i%50 == 0 {
					srv.handleCommand(cl, cmd("MULTI"), io.Discard)
					srv.handleCommand(cl, cmd("SET", "txn"+key, strconv.Itoa(i)), io.Discard)
					srv.handleCommand(cl, cmd("EXEC"), io.Discard)
				}
			}
		})
	}

	rewriter := &client{}
	for range 5 {
		var buf bytes.Buffer
		srv.handleCommand(rewriter, cmd("BGREWRITEAOF"), &buf)
		if buf.String() != rewriteStarted {
			t.Fatalf("BGREWRITEAOF = %q", buf.String())
		}
		srv.rewrites.Wait()
	}
	stop.Store(true)
	wg.Wait()
	if err := log.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	got, want := dataset(replayWithClock(t, path, time.Now)), dataset(s)
	if !slices.Equal(got, want) {
		t.Fatalf("replayed data differs from live store (%d vs %d keys)", len(got), len(want))
	}
}

func TestBGRewriteAOFReplies(t *testing.T) {
	newLogged := func(t *testing.T) *server {
		log, err := aof.Open(filepath.Join(t.TempDir(), "test.aof"), aof.SyncNo)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		srv := newServer(store.NewStore(), log)
		t.Cleanup(func() { srv.rewrites.Wait(); log.Close() })
		return srv
	}

	t.Run("already in progress", func(t *testing.T) {
		srv := newLogged(t)
		if err := srv.aof.BeginRewrite(); err != nil { // as if one were running
			t.Fatal(err)
		}
		want := "-ERR Background append only file rewriting already in progress\r\n"
		if got := run(srv, cmd("BGREWRITEAOF")); got != want {
			t.Fatalf("reply = %q; want %q", got, want)
		}
	})
	t.Run("in a transaction", func(t *testing.T) {
		srv := newLogged(t)
		got := run(srv, cmd("MULTI"), cmd("SET", "k", "v"), cmd("BGREWRITEAOF"), cmd("EXEC"))
		if want := "*2\r\n+OK\r\n" + rewriteStarted; got != want {
			t.Fatalf("EXEC = %q; want %q", got, want)
		}
	})
	t.Run("wrong arity", func(t *testing.T) {
		want := "-ERR wrong number of arguments for 'bgrewriteaof' command\r\n"
		if got := run(newLogged(t), cmd("BGREWRITEAOF", "x")); got != want {
			t.Fatalf("reply = %q; want %q", got, want)
		}
	})
	t.Run("no aof", func(t *testing.T) {
		if got := run(newTestServer(store.NewStore()), cmd("BGREWRITEAOF")); !strings.HasPrefix(got, "-ERR") {
			t.Fatalf("reply = %q; want an error", got)
		}
	})
}

// emitSnapshot writes strings as SET (PXAT only with a TTL) and lists as
// RPUSH chunks of at most rewriteChunk items.
func TestEmitSnapshot(t *testing.T) {
	items := make([]string, 130)
	for i := range items {
		items[i] = strconv.Itoa(i)
	}
	recs := []store.Record{
		{Key: "s", Str: "v"},
		{Key: "t", Str: "v", ExpireAt: time.UnixMilli(1234)},
		{Key: "l", List: items},
	}
	var got [][]string
	emitSnapshot(recs, func(e []string) error { got = append(got, e); return nil })

	want := [][]string{
		{"SET", "s", "v"},
		{"SET", "t", "v", "PXAT", "1234"},
		append([]string{"RPUSH", "l"}, items[:64]...),
		append([]string{"RPUSH", "l"}, items[64:128]...),
		append([]string{"RPUSH", "l"}, items[128:]...),
	}
	if !slices.EqualFunc(got, want, slices.Equal) {
		t.Fatalf("emitted %q; want %q", got, want)
	}
}
