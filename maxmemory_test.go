package main

import (
	"bytes"
	"fmt"
	"io"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/seanprevity/redis-go/aof"
	"github.com/seanprevity/redis-go/resp"
	"github.com/seanprevity/redis-go/store"
)

const oomErr = "-OOM command not allowed when used memory > 'maxmemory'.\r\n"

// Sizes used below: a key like "a" holding "1" is 64+1+1 = 66 bytes, and
// dispatch asks for 64 + (len+16) per argument = 98 bytes before SET a 1.

type step struct {
	cmd  resp.Value
	want string
}

// runSteps sends each command from one client and checks every reply.
func runSteps(t *testing.T, srv *server, steps []step) {
	t.Helper()
	cl := &client{}
	for i, st := range steps {
		var buf bytes.Buffer
		srv.handleCommand(cl, st.cmd, &buf)
		if got := buf.String(); got != st.want {
			t.Fatalf("step %d %q: reply = %q; want %q", i, st.cmd.Array[0].Str, got, st.want)
		}
	}
}

// bulk is s as a RESP bulk string reply.
func bulk(s string) string {
	return "$" + strconv.Itoa(len(s)) + "\r\n" + s + "\r\n"
}

// limitedStore returns a store with the given limit and a clock that tick
// moves forward 1ms, so access order is deterministic.
func limitedStore(limit int64, policy store.Policy) (s *store.Store, tick func()) {
	current := time.UnixMilli(1_000_000)
	s = store.NewStoreWithClock(func() time.Time { return current })
	s.SetMaxMemory(limit, policy)
	return s, func() { current = current.Add(time.Millisecond) }
}

func TestNoEvictionRejectsWrites(t *testing.T) {
	s, _ := limitedStore(200, store.NoEviction)
	runSteps(t, newTestServer(s), []step{
		{cmd("RPUSH", "l", "x", "y"), ":2\r\n"}, // 99 bytes
		{cmd("SET", "a", "1"), "+OK\r\n"},       // 99+98 fits; now 165
		{cmd("SET", "b", "2"), oomErr},          // 165+98 doesn't
		{cmd("INCR", "a"), oomErr},
		{cmd("LPUSH", "l", "z"), oomErr},
		// reads still work
		{cmd("GET", "a"), "$1\r\n1\r\n"},
		{cmd("LRANGE", "l", "0", "-1"), "*2\r\n$1\r\nx\r\n$1\r\ny\r\n"},
		{cmd("DBSIZE"), ":2\r\n"},
		// so do writes that free memory
		{cmd("LPOP", "l"), "$1\r\nx\r\n"},
		{cmd("RPOP", "l"), "$1\r\ny\r\n"}, // list gone; now 66
		{cmd("SET", "b", "2"), "+OK\r\n"},
		{cmd("DEL", "a", "b"), ":2\r\n"},
		{cmd("INFO", "memory"), bulk("# Memory\r\nused_memory:0\r\nmaxmemory:200\r\nmaxmemory_policy:noeviction\r\n")},
	})
}

func TestAllKeysLRUEvictsLeastRecentlyUsed(t *testing.T) {
	s, tick := limitedStore(250, store.AllKeysLRU)
	srv := newTestServer(s)

	for _, k := range []string{"a", "b", "c"} {
		tick()
		runSteps(t, srv, []step{{cmd("SET", k, "1"), "+OK\r\n"}}) // 66 each
	}
	tick()
	runSteps(t, srv, []step{
		{cmd("GET", "a"), "$1\r\n1\r\n"},
		{cmd("EXISTS", "b"), ":1\r\n"}, // not a use
	})
	tick()
	runSteps(t, srv, []step{
		{cmd("SET", "d", "1"), "+OK\r\n"}, // 198+98 > 250: evicts b
		{cmd("EXISTS", "a", "b", "c", "d"), ":3\r\n"},
		{cmd("EXISTS", "b"), ":0\r\n"},
		{cmd("DBSIZE"), ":3\r\n"},
		{cmd("INFO", "memory", "stats"), bulk("# Memory\r\nused_memory:198\r\nmaxmemory:250\r\nmaxmemory_policy:allkeys-lru\r\n" +
			"\r\n# Stats\r\nevicted_keys:1\r\n")},
	})
}

// loggedEntries reads back every entry in the AOF at path.
func loggedEntries(t *testing.T, path string) [][]string {
	t.Helper()
	l, err := aof.Open(path, aof.SyncNo)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer l.Close()
	var entries [][]string
	if err := l.Load(func(v resp.Value) { entries = append(entries, stringArgs(v.Array)) }); err != nil {
		t.Fatalf("Load: %v", err)
	}
	return entries
}

// An eviction is logged as DEL just before the command that needed the room,
// inside MULTI ... EXEC when that command was in a transaction.
func TestEvictionsAreLoggedAsDel(t *testing.T) {
	tests := []struct {
		name string
		cmds []resp.Value
		want [][]string // entries after the three setup SETs
	}{
		{"plain command", []resp.Value{cmd("SET", "d", "1")},
			[][]string{{"DEL", "a"}, {"SET", "d", "1"}}},
		{"in a transaction", []resp.Value{cmd("MULTI"), cmd("SET", "d", "1"), cmd("EXEC")},
			[][]string{{"MULTI"}, {"DEL", "a"}, {"SET", "d", "1"}, {"EXEC"}}},
		{"command fails after evicting", []resp.Value{cmd("SET", "d", "1", "BAD")},
			[][]string{{"DEL", "a"}}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "test.aof")
			log, err := aof.Open(path, aof.SyncNo)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			s, tick := limitedStore(250, store.AllKeysLRU)
			srv := newServer(s, log)
			cl := &client{}
			for _, k := range []string{"a", "b", "c"} {
				tick()
				srv.handleCommand(cl, cmd("SET", k, "1"), io.Discard)
			}
			tick()
			for _, c := range tt.cmds {
				srv.handleCommand(cl, c, io.Discard)
			}
			if err := log.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			got := loggedEntries(t, path)[3:]
			if !slices.EqualFunc(got, tt.want, slices.Equal) {
				t.Fatalf("logged %q; want %q", got, tt.want)
			}
		})
	}
}

// An OOM inside EXEC fills only that command's reply slot.
func TestExecOOMFillsSlot(t *testing.T) {
	s, _ := limitedStore(200, store.NoEviction)
	runSteps(t, newTestServer(s), []step{
		{cmd("SET", "a", "1"), "+OK\r\n"},
		{cmd("SET", "b", "1"), "+OK\r\n"}, // 132
		{cmd("MULTI"), "+OK\r\n"},
		{cmd("SET", "c", "1"), "+QUEUED\r\n"},
		{cmd("GET", "a"), "+QUEUED\r\n"},
		{cmd("DEL", "b"), "+QUEUED\r\n"},
		{cmd("SET", "c", "1"), "+QUEUED\r\n"}, // fits once b is gone
		{cmd("EXEC"), "*4\r\n" + oomErr + "$1\r\n1\r\n:1\r\n+OK\r\n"},
	})
}

// Run a random mix of commands against a small limit so many keys are
// evicted, then replay the AOF into a fresh server: it must hold exactly the
// same data and the same memory estimate.
func TestReplayAfterEvictionsMatchesLiveStore(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.aof")
	log, err := aof.Open(path, aof.SyncNo)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	s, tick := limitedStore(1500, store.AllKeysLRU)
	srv1 := newServer(s, log)

	r := rand.New(rand.NewPCG(1, 2))
	key := func() string { return "k" + strconv.Itoa(r.IntN(30)) }
	cl := &client{}
	for range 2000 {
		tick()
		var c resp.Value
		switch r.IntN(8) {
		case 0, 1:
			c = cmd("SET", key(), fmt.Sprintf("%0*d", r.IntN(40), 0))
		case 2, 3:
			c = cmd("GET", key())
		case 4:
			c = cmd("RPUSH", key(), "a", "bb", "ccc")
		case 5:
			c = cmd("LPOP", key())
		case 6:
			c = cmd("INCR", key())
		case 7:
			// a small transaction
			k := key()
			srv1.handleCommand(cl, cmd("MULTI"), io.Discard)
			srv1.handleCommand(cl, cmd("SET", k, "txn"), io.Discard)
			srv1.handleCommand(cl, cmd("LRANGE", key(), "0", "-1"), io.Discard)
			c = cmd("EXEC")
		}
		srv1.handleCommand(cl, c, io.Discard)
	}
	if err := log.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	used1, _, _, evicted := s.MemoryInfo()
	if evicted == 0 {
		t.Fatal("no keys were evicted; the test isn't exercising eviction")
	}

	srv2 := replay(t, path)
	if got, want := run(srv2, cmd("DBSIZE")), run(srv1, cmd("DBSIZE")); got != want {
		t.Fatalf("DBSIZE after replay = %q; live = %q", got, want)
	}
	for i := range 30 {
		k := "k" + strconv.Itoa(i)
		for _, c := range []resp.Value{cmd("GET", k), cmd("LRANGE", k, "0", "-1")} {
			if got, want := run(srv2, c), run(srv1, c); got != want {
				t.Errorf("%s %s after replay = %q; live = %q", c.Array[0].Str, k, got, want)
			}
		}
	}
	if used2, _, _, _ := srv2.store.MemoryInfo(); used2 != used1 {
		t.Errorf("used_memory after replay = %d; live = %d", used2, used1)
	}
}
