package main

import (
	"bytes"
	"io"
	"net"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seanprevity/redis-go/aof"
	"github.com/seanprevity/redis-go/resp"
	"github.com/seanprevity/redis-go/store"
)

// serveOn serves srv on a free local port until the test ends.
func serveOn(t *testing.T, srv *server) net.Listener {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	go srv.serve(ln)
	t.Cleanup(func() { srv.shutdown(ln, time.Second) })
	return ln
}

// startPrimary serves a primary (no AOF) around st.
func startPrimary(t *testing.T, st *store.Store) (*server, net.Listener) {
	t.Helper()
	srv := newServer(st, nil)
	return srv, serveOn(t, srv)
}

// startReplica makes a new server (logging to log, which may be nil) a
// replica of the server on primary.
func startReplica(t *testing.T, primary net.Listener, log *aof.AOF) *server {
	t.Helper()
	srv := newServer(store.NewStore(), log)
	srv.linkRetry = 20 * time.Millisecond
	host, port, _ := net.SplitHostPort(primary.Addr().String())
	srv.writeMu.Lock()
	srv.startLink(host, port)
	srv.writeMu.Unlock()
	t.Cleanup(srv.stopReplication)
	return srv
}

// waitFor polls cond until it's true or 5s pass.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// waitCaughtUp waits until replica's link is up and has applied every byte
// primary has fed.
func waitCaughtUp(t *testing.T, primary, replica *server) {
	t.Helper()
	waitFor(t, "replica to catch up", func() bool {
		l := replica.link.Load()
		return l != nil && l.up.Load() && l.offset.Load() == primary.masterOffset.Load()
	})
}

func connectedReplicas(srv *server) int {
	srv.replMu.Lock()
	defer srv.replMu.Unlock()
	return len(srv.replicas)
}

func assertSameData(t *testing.T, replica, primary *store.Store) {
	t.Helper()
	got, want := dataset(replica), dataset(primary)
	if !slices.Equal(got, want) {
		t.Fatalf("replica data differs (%d vs %d keys)\n got: %.500q\nwant: %.500q", len(got), len(want), got, want)
	}
}

// A new replica gets every unexpired key, with list order, binary values and
// absolute TTLs intact.
func TestFullSync(t *testing.T) {
	current := time.Now()
	st := store.NewStoreWithClock(func() time.Time { return current })
	primary, ln := startPrimary(t, st)
	do := func(parts ...string) string { return run(primary, cmd(parts...)) }

	do("SET", "a", "1")
	do("SET", "ttl", "v", "EX", "100")
	do("SET", "expired", "v", "PX", "10")
	do("SET", "binary", "a\r\nb\x00c")
	for i := range 200 {
		do("RPUSH", "long", strconv.Itoa(i))
	}
	for range 5 {
		do("INCR", "n")
	}
	current = current.Add(time.Second) // before the replica starts, so no race on the clock

	replica := startReplica(t, ln, nil)
	waitCaughtUp(t, primary, replica)
	assertSameData(t, replica.store, st)
	if n := replica.store.DBSize(); n != 5 {
		t.Fatalf("replica has %d keys; want 5 (no expired key)", n)
	}
}

// After the sync, every kind of write reaches the replica, including
// transactions, evictions (as DEL) and FLUSHALL.
func TestStreamingWrites(t *testing.T) {
	st := store.NewStore()
	st.SetMaxMemory(4000, store.AllKeysLRU)
	primary, ln := startPrimary(t, st)
	replica := startReplica(t, ln, nil)
	waitCaughtUp(t, primary, replica)
	do := func(cmds ...resp.Value) string { return run(primary, cmds...) }

	for i := range 10 {
		do(cmd("INCR", "n"))
		do(cmd("RPUSH", "l", strconv.Itoa(i)))
		do(cmd("LPUSH", "l", "f"+strconv.Itoa(i)))
	}
	do(cmd("LPOP", "l"))
	do(cmd("RPOP", "l"))
	do(cmd("MULTI"), cmd("SET", "t", "1"), cmd("INCR", "t"), cmd("DEL", "n"), cmd("EXEC"))
	for i := range 100 { // well over maxmemory: the primary evicts
		do(cmd("SET", "key"+strconv.Itoa(i), strings.Repeat("x", 100)))
	}
	if _, _, _, evicted := st.MemoryInfo(); evicted == 0 {
		t.Fatal("primary evicted nothing; the test needs evictions")
	}
	waitCaughtUp(t, primary, replica)
	assertSameData(t, replica.store, st)

	do(cmd("FLUSHALL"))
	do(cmd("SET", "after", "flush"))
	waitCaughtUp(t, primary, replica)
	assertSameData(t, replica.store, st)
	if _, _, _, evicted := replica.store.MemoryInfo(); evicted != 0 {
		t.Fatalf("replica evicted %d keys itself; want 0", evicted)
	}
}

// Clients keep writing while a replica does its full sync. Every write must
// end up on the replica exactly once.
func TestWritesDuringFullSync(t *testing.T) {
	st := store.NewStore()
	primary, ln := startPrimary(t, st)
	for i := range 20_000 {
		primary.handleCommand(&client{}, cmd("SET", "bulk"+strconv.Itoa(i), strings.Repeat("x", 50)), io.Discard)
	}

	const writers = 8
	var stop atomic.Bool
	var ops atomic.Int64
	var wg sync.WaitGroup
	for g := range writers {
		wg.Go(func() {
			cl := &client{}
			key := strconv.Itoa(g)
			for i := 0; !stop.Load(); i++ {
				primary.handleCommand(cl, cmd("INCR", "counter"+key), io.Discard)
				primary.handleCommand(cl, cmd("RPUSH", "list"+key, strconv.Itoa(i)), io.Discard)
				if i%50 == 0 {
					primary.handleCommand(cl, cmd("MULTI"), io.Discard)
					primary.handleCommand(cl, cmd("SET", "txn"+key, strconv.Itoa(i)), io.Discard)
					primary.handleCommand(cl, cmd("EXEC"), io.Discard)
				}
				ops.Add(1)
			}
		})
	}

	waitFor(t, "writers to start", func() bool { return ops.Load() > 100 })
	replica := startReplica(t, ln, nil)
	waitFor(t, "full sync", func() bool { return replica.link.Load().up.Load() })
	before := ops.Load()
	waitFor(t, "writes after the sync", func() bool { return ops.Load() > before+1000 })
	stop.Store(true)
	wg.Wait()

	waitCaughtUp(t, primary, replica)
	assertSameData(t, replica.store, st)
}

// A replica refuses writes from its own clients (exact Redis text), and
// REPLICAOF NO ONE makes it a writable primary that keeps its data.
func TestReplicaIsReadOnly(t *testing.T) {
	const (
		readOnly  = "-READONLY You can't write against a read only replica.\r\n"
		execAbort = "-EXECABORT Transaction discarded because of previous errors.\r\n"
	)
	primary, ln := startPrimary(t, store.NewStore())
	run(primary, cmd("SET", "k", "v"))
	replica := startReplica(t, ln, nil)
	waitCaughtUp(t, primary, replica)

	tests := []struct {
		name string
		cmds []resp.Value
		want string
	}{
		{"set", []resp.Value{cmd("SET", "k", "x")}, readOnly},
		{"incr", []resp.Value{cmd("INCR", "n")}, readOnly},
		{"flushall", []resp.Value{cmd("FLUSHALL")}, readOnly},
		{"get", []resp.Value{cmd("GET", "k")}, "$1\r\nv\r\n"},
		{"write queued in multi", []resp.Value{cmd("MULTI"), cmd("SET", "k", "x")}, readOnly},
		{"exec after refused write", []resp.Value{cmd("MULTI"), cmd("SET", "k", "x"), cmd("EXEC")}, execAbort},
		{"reads in multi", []resp.Value{cmd("MULTI"), cmd("GET", "k"), cmd("EXEC")}, "*1\r\n$1\r\nv\r\n"},
		{"replicaof in multi", []resp.Value{cmd("MULTI"), cmd("REPLICAOF", "NO", "ONE")},
			"-ERR Command not allowed inside a transaction\r\n"},
		{"same primary", []resp.Value{cmd("REPLICAOF", ln.Addr().(*net.TCPAddr).IP.String(), strconv.Itoa(ln.Addr().(*net.TCPAddr).Port))},
			"+OK Already connected to specified master\r\n"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := run(replica, tt.cmds...); got != tt.want {
				t.Fatalf("reply = %q; want %q", got, tt.want)
			}
		})
	}

	if got := run(replica, cmd("REPLICAOF", "no", "one")); got != "+OK\r\n" {
		t.Fatalf("REPLICAOF NO ONE = %q", got)
	}
	waitFor(t, "primary to drop the replica", func() bool { return connectedReplicas(primary) == 0 })
	run(primary, cmd("SET", "k", "changed-on-old-primary"))
	if got := run(replica, cmd("SET", "k2", "v2")); got != "+OK\r\n" {
		t.Fatalf("SET after promotion = %q", got)
	}
	if got := run(replica, cmd("GET", "k")); got != "$1\r\nv\r\n" {
		t.Fatalf("GET k after promotion = %q; want the synced value", got)
	}
}

// When the link drops, the replica reconnects, does a new full sync, and gets
// the writes it missed.
func TestReplicaReconnects(t *testing.T) {
	st := store.NewStore()
	primary, ln := startPrimary(t, st)
	replica := startReplica(t, ln, nil)
	run(primary, cmd("SET", "before", "1"))
	waitCaughtUp(t, primary, replica)

	primary.replMu.Lock()
	for r := range primary.replicas {
		r.drop()
	}
	primary.replMu.Unlock()
	for range 100 {
		run(primary, cmd("INCR", "missed"))
	}

	waitCaughtUp(t, primary, replica)
	assertSameData(t, replica.store, st)
	if n := replica.link.Load().syncs.Load(); n < 2 {
		t.Fatalf("full syncs = %d; want at least 2", n)
	}
}

// A replica that stops reading is dropped once it falls too far behind;
// writers on the primary never wait for it.
func TestSlowReplicaIsDropped(t *testing.T) {
	st := store.NewStore()
	primary, ln := startPrimary(t, st)
	primary.replicaBufferLimit = 64 << 10

	stalled, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer stalled.Close()
	resp.WriteArray(stalled, []string{"PSYNC", "?", "-1"}) // and never read
	waitFor(t, "stalled replica to register", func() bool { return connectedReplicas(primary) == 1 })

	value := strings.Repeat("x", 10_000)
	for i := 0; connectedReplicas(primary) > 0; i++ {
		if i == 10_000 { // 100 MB
			t.Fatal("stalled replica was never dropped")
		}
		run(primary, cmd("SET", "k"+strconv.Itoa(i%100), value))
	}

	// A healthy replica still syncs normally.
	replica := startReplica(t, ln, nil)
	waitCaughtUp(t, primary, replica)
	assertSameData(t, replica.store, st)
}

// A replica logs the full sync as one MULTI FLUSHALL ... EXEC transaction and
// then the stream, so it restarts from its own AOF with the same data.
func TestReplicaRestartsFromItsAOF(t *testing.T) {
	st := store.NewStore()
	primary, ln := startPrimary(t, st)
	run(primary, cmd("SET", "synced", "1"))
	run(primary, cmd("RPUSH", "l", "a", "b"))

	path := filepath.Join(t.TempDir(), "replica.aof")
	log, err := aof.Open(path, aof.SyncNo)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { log.Close() })
	replica := startReplica(t, ln, log)
	waitCaughtUp(t, primary, replica)

	run(primary, cmd("MULTI"), cmd("INCR", "n"), cmd("SET", "streamed", "1"), cmd("EXEC"))
	run(primary, cmd("DEL", "synced"))
	waitCaughtUp(t, primary, replica)
	replica.stopReplication()
	if err := log.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	entries := loggedEntries(t, path)
	if len(entries) < 2 || entries[0][0] != "MULTI" || entries[1][0] != "FLUSHALL" {
		t.Fatalf("AOF starts with %q; want MULTI, FLUSHALL", entries[:min(2, len(entries))])
	}
	assertSameData(t, replayWithClock(t, path, time.Now), st)
}

// A replica can itself have replicas: everything it applies is fed on.
func TestChainedReplicas(t *testing.T) {
	st := store.NewStore()
	primary, ln := startPrimary(t, st)
	run(primary, cmd("SET", "a", "1"))
	middle := startReplica(t, ln, nil)
	last := startReplica(t, serveOn(t, middle), nil)

	for i := range 50 {
		run(primary, cmd("RPUSH", "l", strconv.Itoa(i)))
	}
	waitCaughtUp(t, primary, middle)
	waitCaughtUp(t, middle, last)
	assertSameData(t, last.store, st)
}

// Shutdown with a replica attached drains it like any connection.
func TestShutdownWithReplica(t *testing.T) {
	primary, ln := startPrimary(t, store.NewStore())
	replica := startReplica(t, ln, nil)
	run(primary, cmd("SET", "k", "v"))
	waitCaughtUp(t, primary, replica)

	if forced := primary.shutdown(ln, 5*time.Second); forced != 0 {
		t.Fatalf("shutdown force-closed %d connections; want 0", forced)
	}
	waitFor(t, "link to go down", func() bool { return !replica.link.Load().up.Load() })
}

func TestReplicationCommands(t *testing.T) {
	tests := []struct {
		name string
		cmds []resp.Value
		want string
	}{
		{"replicaof no args", []resp.Value{cmd("REPLICAOF", "host")}, "-ERR wrong number of arguments for 'replicaof' command\r\n"},
		{"replicaof bad port", []resp.Value{cmd("REPLICAOF", "host", "abc")}, "-ERR Invalid master port\r\n"},
		{"replicaof port too big", []resp.Value{cmd("REPLICAOF", "host", "70000")}, "-ERR Invalid master port\r\n"},
		{"replicaof no one on a primary", []resp.Value{cmd("REPLICAOF", "NO", "ONE")}, "+OK\r\n"},
		{"flushall", []resp.Value{cmd("SET", "a", "1"), cmd("RPUSH", "l", "x"), cmd("FLUSHALL"), cmd("DBSIZE")}, ":0\r\n"},
		{"flushall async", []resp.Value{cmd("FLUSHALL", "async")}, "+OK\r\n"},
		{"flushall bad option", []resp.Value{cmd("FLUSHALL", "now")}, "-ERR syntax error\r\n"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := run(newTestServer(store.NewStore()), tt.cmds...); got != tt.want {
				t.Fatalf("reply = %q; want %q", got, tt.want)
			}
		})
	}
}

func TestInfoReplication(t *testing.T) {
	primary, ln := startPrimary(t, store.NewStore())
	replica := startReplica(t, ln, nil)
	run(primary, cmd("SET", "k", "v"))
	waitCaughtUp(t, primary, replica)

	_, port, _ := net.SplitHostPort(ln.Addr().String())
	offset := strconv.FormatInt(primary.masterOffset.Load(), 10)
	checks := []struct {
		srv  *server
		want []string
	}{
		{primary, []string{"# Replication\r\n", "role:master\r\n", "connected_slaves:1\r\n",
			"master_replid:" + primary.replid + "\r\n", "master_repl_offset:" + offset + "\r\n"}},
		{replica, []string{"role:slave\r\n", "master_host:127.0.0.1\r\n", "master_port:" + port + "\r\n",
			"master_link_status:up\r\n", "slave_repl_offset:" + offset + "\r\n"}},
	}
	for _, c := range checks {
		var buf bytes.Buffer
		c.srv.handleCommand(&client{}, cmd("INFO", "replication"), &buf)
		for _, w := range c.want {
			if !strings.Contains(buf.String(), w) {
				t.Errorf("INFO replication = %q; missing %q", buf.String(), w)
			}
		}
	}
}

func TestEncodedLen(t *testing.T) {
	for _, e := range [][]string{{"PING"}, {"SET", "k", ""}, {"RPUSH", "l", strings.Repeat("x", 1234), "a\r\nb"}} {
		var b bytes.Buffer
		resp.WriteArray(&b, e)
		if got := encodedLen(e); got != int64(b.Len()) {
			t.Errorf("encodedLen(%q) = %d; want %d", e, got, b.Len())
		}
	}
}
