package main

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"net"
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
	"github.com/seanprevity/redis-go/resp"
	"github.com/seanprevity/redis-go/store"
)

// builds a command Value as an array of bulk strings.
func cmd(parts ...string) resp.Value {
	arr := make([]resp.Value, len(parts))
	for i, p := range parts {
		arr[i] = resp.Value{Typ: '$', Str: p}
	}
	return resp.Value{Typ: '*', Array: arr}
}

// newTestServer builds a server around st with no AOF.
func newTestServer(st *store.Store) *server {
	return newServer(st, nil)
}

func TestCommandReplies(t *testing.T) {
	const (
		syntaxErr    = "-ERR syntax error\r\n"
		notIntErr    = "-ERR value is not an integer or out of range\r\n"
		badExpireErr = "-ERR invalid expire time in 'set' command\r\n"
		notArrayErr  = "-ERR expected array of bulk strings\r\n"
	)
	wrongArgs := func(name string) string {
		return "-ERR wrong number of arguments for '" + name + "' command\r\n"
	}

	tests := []struct {
		name string
		cmd  resp.Value
		want string
	}{
		// dispatch
		{"unknown command", cmd("FOO"), "-ERR unknown command 'FOO'\r\n"},
		// The expected strings below are byte-for-byte what Redis 8.12 replies.
		{"unknown command with args", cmd("foo", "a", "b"), "-ERR unknown command 'foo', with args beginning with: 'a' 'b' \r\n"},
		{"unknown command args share 128 bytes", cmd("FOO", strings.Repeat("a", 100), strings.Repeat("b", 100), "c"),
			"-ERR unknown command 'FOO', with args beginning with: '" + strings.Repeat("a", 100) + "' '" + strings.Repeat("b", 25) + "' \r\n"},
		{"unknown command long arg", cmd("FOO", strings.Repeat("a", 140)),
			"-ERR unknown command 'FOO', with args beginning with: '" + strings.Repeat("a", 128) + "' \r\n"},
		{"unknown command long name", cmd(strings.Repeat("N", 140)), "-ERR unknown command '" + strings.Repeat("N", 128) + "'\r\n"},
		{"unknown command CRLF in arg", cmd("FOO", "a\r\nb!"), "-ERR unknown command 'FOO', with args beginning with: 'a  b!' \r\n"},
		{"unknown empty command", cmd(""), "-ERR unknown command ''\r\n"},
		{"lowercase command", cmd("ping"), "+PONG\r\n"},
		{"not an array", resp.Value{Typ: '$', Str: "PING"}, notArrayErr},
		{"empty array", resp.Value{Typ: '*', Array: []resp.Value{}}, notArrayErr},

		// PING / ECHO
		{"ping", cmd("PING"), "+PONG\r\n"},
		{"ping with message", cmd("PING", "hi"), "$2\r\nhi\r\n"},
		{"ping too many args", cmd("PING", "a", "b"), wrongArgs("ping")},
		{"echo", cmd("ECHO", "hello"), "$5\r\nhello\r\n"},
		{"echo no args", cmd("ECHO"), wrongArgs("echo")},
		{"echo too many args", cmd("ECHO", "a", "b"), wrongArgs("echo")},

		// GET
		{"get missing key", cmd("GET", "nope"), "$-1\r\n"},
		{"get no args", cmd("GET"), wrongArgs("get")},

		// SET
		{"set", cmd("SET", "k", "v"), "+OK\r\n"},
		{"set EX", cmd("SET", "k", "v", "EX", "10"), "+OK\r\n"},
		{"set PX", cmd("SET", "k", "v", "PX", "500"), "+OK\r\n"},
		{"set lowercase option", cmd("SET", "k", "v", "px", "500"), "+OK\r\n"},
		{"set missing value", cmd("SET", "k"), wrongArgs("set")},
		{"set EX missing number", cmd("SET", "k", "v", "EX"), syntaxErr},
		{"set EX non-numeric", cmd("SET", "k", "v", "EX", "abc"), notIntErr},
		{"set EX zero", cmd("SET", "k", "v", "EX", "0"), badExpireErr},
		{"set PX negative", cmd("SET", "k", "v", "PX", "-5"), badExpireErr},
		{"set EX and PX together", cmd("SET", "k", "v", "EX", "10", "PX", "100"), syntaxErr},
		{"set unknown option", cmd("SET", "k", "v", "FOO", "5"), syntaxErr},

		// TTL
		{"ttl too many args", cmd("TTL", "a", "b"), wrongArgs("ttl")},
		{"ttl missing key", cmd("TTL", "missing"), ":-2\r\n"},
		{"ttl no args", cmd("TTL"), wrongArgs("ttl")},

		// PTTL
		{"pttl no args", cmd("PTTL"), wrongArgs("pttl")},
		{"pttl missing key", cmd("PTTL", "mising"), ":-2\r\n"},

		// INCR
		{"incr new key", cmd("INCR", "n"), ":1\r\n"},
		{"incr no args", cmd("INCR"), wrongArgs("incr")},

		// DECR
		{"decr new key", cmd("DECR", "n"), ":-1\r\n"},
		{"decr no args", cmd("DECR"), wrongArgs("decr")},

		// DEL
		{"del missing key", cmd("DEL", "never"), ":0\r\n"},
		{"del no args", cmd("DEL"), wrongArgs("del")},

		// EXISTS
		{"exists missing key", cmd("EXISTS", "nope"), ":0\r\n"},
		{"exists no args", cmd("EXISTS"), wrongArgs("exists")},

		// PUSH
		{"lpush no values", cmd("LPUSH", "k"), wrongArgs("lpush")},
		{"rpush no values", cmd("RPUSH", "k"), wrongArgs("rpush")},
		{"rpush new key", cmd("RPUSH", "l", "a", "b"), ":2\r\n"},

		// POP
		{"lpop no args", cmd("LPOP"), wrongArgs("lpop")},
		{"rpop no args", cmd("RPOP"), wrongArgs("rpop")},
		{"lpop missing key", cmd("LPOP", "nope"), "$-1\r\n"},
		{"rpop missing key", cmd("RPOP", "nope"), "$-1\r\n"},

		// LLEN
		{"llen no args", cmd("LLEN"), wrongArgs("llen")},
		{"llen missing key", cmd("LLEN", "nope"), ":0\r\n"},

		// LRANGE
		{"lrange too few args", cmd("LRANGE", "k", "0"), wrongArgs("lrange")},
		{"lrange non-integer start", cmd("LRANGE", "k", "a", "1"), notIntErr},
		{"lrange non-integer stop", cmd("LRANGE", "k", "0", "b"), notIntErr},
		{"lrange missing key", cmd("LRANGE", "nope", "0", "-1"), "*0\r\n"},

		// DBSIZE / INFO
		{"dbsize empty", cmd("DBSIZE"), ":0\r\n"},
		{"dbsize with args", cmd("DBSIZE", "x"), wrongArgs("dbsize")},
		{"info memory", cmd("INFO", "MEMORY"), bulk("# Memory\r\nused_memory:0\r\nmaxmemory:0\r\nmaxmemory_policy:noeviction\r\n")},
		{"info stats", cmd("INFO", "stats"), bulk("# Stats\r\nevicted_keys:0\r\n")},
		{"info unknown section", cmd("INFO", "nope"), "$0\r\n\r\n"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var buf bytes.Buffer
			newTestServer(store.NewStore()).handleCommand(&client{}, tt.cmd, &buf)

			if got := buf.String(); got != tt.want {
				t.Errorf("reply = %q; want %q", got, tt.want)
			}
		})
	}
}

// run sends commands in order from one client (like one connection) and
// returns the last reply.
func run(srv *server, cmds ...resp.Value) string {
	var buf bytes.Buffer
	cl := &client{}
	for _, c := range cmds {
		buf.Reset()
		srv.handleCommand(cl, c, &buf)
	}
	return buf.String()
}

func TestCommandSequences(t *testing.T) {
	const wrongType = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
	tests := []struct {
		name string
		cmds []resp.Value
		want string
	}{
		// GET
		{"get after set", []resp.Value{cmd("SET", "k", "v"), cmd("GET", "k")}, "$1\r\nv\r\n"},
		{"get after del", []resp.Value{cmd("SET", "k", "v"), cmd("DEL", "k"), cmd("GET", "k")}, "$-1\r\n"},
		{"get on list", []resp.Value{cmd("RPUSH", "l", "a"), cmd("GET", "l")}, wrongType},

		// SET
		{"set replaces list", []resp.Value{cmd("RPUSH", "l", "a"), cmd("SET", "l", "v"), cmd("GET", "l")}, "$1\r\nv\r\n"},

		// INCR
		{"incr existing", []resp.Value{cmd("SET", "n", "5"), cmd("INCR", "n")}, ":6\r\n"},
		{"incr non-integer", []resp.Value{cmd("SET", "k", "abc"), cmd("INCR", "k")},
			"-ERR value is not an integer or out of range\r\n"},
		{"incr on list", []resp.Value{cmd("RPUSH", "l", "a"), cmd("INCR", "l")}, wrongType},

		// DEL
		{"del counts existing only", []resp.Value{cmd("SET", "a", "1"), cmd("SET", "b", "2"), cmd("DEL", "a", "b", "c")}, ":2\r\n"},
		{"del on list", []resp.Value{cmd("RPUSH", "l", "a", "b"), cmd("DEL", "l")}, ":1\r\n"},

		// EXISTS
		{"exists counts duplicates", []resp.Value{cmd("SET", "a", "1"), cmd("EXISTS", "a", "a", "b")}, ":2\r\n"},
		{"exists on list", []resp.Value{cmd("RPUSH", "l", "a"), cmd("EXISTS", "l")}, ":1\r\n"},

		// TTL
		{"ttl without expiry", []resp.Value{cmd("SET", "k", "v"), cmd("TTL", "k")}, ":-1\r\n"},
		{"ttl with expiry", []resp.Value{cmd("SET", "k", "v", "EX", "100"), cmd("TTL", "k")}, ":100\r\n"},

		// PUSH
		{"push returns total length", []resp.Value{cmd("RPUSH", "l", "a"), cmd("LPUSH", "l", "b", "c")}, ":3\r\n"},
		{"lpush reverses order", []resp.Value{cmd("LPUSH", "l", "a", "b", "c"), cmd("LRANGE", "l", "0", "-1")},
			"*3\r\n$1\r\nc\r\n$1\r\nb\r\n$1\r\na\r\n"},
		{"lpush on string", []resp.Value{cmd("SET", "k", "v"), cmd("LPUSH", "k", "x")}, wrongType},

		// POP
		{"lpop", []resp.Value{cmd("RPUSH", "l", "a", "b"), cmd("LPOP", "l")}, "$1\r\na\r\n"},
		{"rpop", []resp.Value{cmd("RPUSH", "l", "a", "b"), cmd("RPOP", "l")}, "$1\r\nb\r\n"},
		{"pop last element deletes key", []resp.Value{cmd("RPUSH", "l", "a"), cmd("LPOP", "l"), cmd("EXISTS", "l")}, ":0\r\n"},

		// LLEN
		{"llen", []resp.Value{cmd("RPUSH", "l", "a", "b", "c"), cmd("LLEN", "l")}, ":3\r\n"},
		{"llen on string", []resp.Value{cmd("SET", "k", "v"), cmd("LLEN", "k")}, wrongType},

		// LRANGE
		{"rpush then lrange", []resp.Value{cmd("RPUSH", "l", "a", "b", "c"), cmd("LRANGE", "l", "0", "-1")},
			"*3\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n"},
		{"lrange clamps indexes", []resp.Value{cmd("RPUSH", "l", "a", "b", "c"), cmd("LRANGE", "l", "-2", "100")},
			"*2\r\n$1\r\nb\r\n$1\r\nc\r\n"},
		{"lrange on string", []resp.Value{cmd("SET", "k", "v"), cmd("LRANGE", "k", "0", "-1")}, wrongType},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := run(newTestServer(store.NewStore()), tt.cmds...); got != tt.want {
				t.Errorf("reply = %q; want %q", got, tt.want)
			}
		})
	}
}

func TestSetExpiryUnits(t *testing.T) {
	start := time.UnixMilli(1_000_000)
	tests := []struct {
		name       string
		args       []string
		stillAlive time.Duration
		goneAfter  time.Duration
	}{
		{"EX is seconds", []string{"SET", "k", "v", "EX", "10"}, 9 * time.Second, 11 * time.Second},
		{"PX is milliseconds", []string{"SET", "k", "v", "PX", "500"}, 499 * time.Millisecond, 501 * time.Millisecond},
		{"EXAT is unix seconds", []string{"SET", "k", "v", "EXAT", "1010"}, 9 * time.Second, 11 * time.Second},
		{"PXAT is unix milliseconds", []string{"SET", "k", "v", "PXAT", "1000500"}, 499 * time.Millisecond, 501 * time.Millisecond},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			current := start
			s := store.NewStoreWithClock(func() time.Time { return current })

			newTestServer(s).handleCommand(&client{}, cmd(tt.args...), io.Discard)

			current = start.Add(tt.stillAlive)
			if _, ok, _ := s.Get("k"); !ok {
				t.Fatalf("key gone after %v; should still exist", tt.stillAlive)
			}

			current = start.Add(tt.goneAfter)
			if _, ok, _ := s.Get("k"); ok {
				t.Fatalf("key still exists after %v; should be gone", tt.goneAfter)
			}
		})
	}
}

// checks what each handler returns for the AOF.
func TestLoggedEntries(t *testing.T) {
	tests := []struct {
		name  string
		setup []resp.Value
		cmd   resp.Value
		want  []string
	}{
		// logged
		{"set", nil, cmd("SET", "k", "v"), []string{"SET", "k", "v"}},
		{"lowercase logged uppercase", nil, cmd("set", "k", "v"), []string{"SET", "k", "v"}},
		{"incr", nil, cmd("INCR", "n"), []string{"INCR", "n"}},
		{"lpush", nil, cmd("lpush", "l", "a", "b"), []string{"LPUSH", "l", "a", "b"}},
		{"del existing", []resp.Value{cmd("SET", "k", "v")}, cmd("DEL", "k"), []string{"DEL", "k"}},
		{"lpop existing", []resp.Value{cmd("RPUSH", "l", "a")}, cmd("LPOP", "l"), []string{"LPOP", "l"}},

		// not logged
		{"get", nil, cmd("GET", "k"), nil},
		{"set syntax error", nil, cmd("SET", "k", "v", "FOO"), nil},
		{"incr wrong type", []resp.Value{cmd("RPUSH", "l", "a")}, cmd("INCR", "l"), nil},
		{"del missing key", nil, cmd("DEL", "k"), nil},
		{"lpop missing key", nil, cmd("LPOP", "l"), nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := store.NewStore()
			run(newTestServer(s), tt.setup...)

			name := strings.ToUpper(tt.cmd.Array[0].Str)
			got := commandHandlers[name].handler(tt.cmd.Array[1:], io.Discard, s)

			if (got == nil) != (tt.want == nil) || !slices.Equal(got, tt.want) {
				t.Errorf("logged %q; want %q", got, tt.want)
			}
		})
	}
}

// run commands with an AOF, then replay into a fresh store.
func TestReplayRestoresState(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.aof")

	log, err := aof.Open(path, aof.SyncNo)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	srv1 := newServer(store.NewStore(), log)
	for _, c := range []resp.Value{
		cmd("SET", "k", "v"),
		cmd("RPUSH", "l", "a", "b"),
		cmd("INCR", "n"),
		cmd("INCR", "n"),
		cmd("SET", "gone", "x"),
		cmd("DEL", "gone"),
		cmd("LPOP", "l"),
		cmd("GET", "k"),
	} {
		srv1.handleCommand(&client{}, c, io.Discard)
	}

	if err := log.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	log2, err := aof.Open(path, aof.SyncNo)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer log2.Close()

	srv2 := newTestServer(store.NewStore())
	if err := srv2.replay(log2); err != nil {
		t.Fatalf("Load: %v", err)
	}

	checks := []struct {
		cmd  resp.Value
		want string
	}{
		{cmd("GET", "k"), "$1\r\nv\r\n"},
		{cmd("LRANGE", "l", "0", "-1"), "*1\r\n$1\r\nb\r\n"},
		{cmd("GET", "n"), "$1\r\n2\r\n"},
		{cmd("EXISTS", "gone"), ":0\r\n"},
	}
	for _, c := range checks {
		if got := run(srv2, c.cmd); got != c.want {
			t.Errorf("%v after replay = %q; want %q", c.cmd.Array[0].Str, got, c.want)
		}
	}
}

// every expiry in the logs should be PXAT
func TestSetLogsAbsoluteExpiry(t *testing.T) {
	start := time.UnixMilli(1_000_000)

	tests := []struct {
		name string
		cmd  resp.Value
		want []string
	}{
		{"no expiry", cmd("SET", "k", "v"), []string{"SET", "k", "v"}},
		{"EX", cmd("SET", "k", "v", "EX", "10"), []string{"SET", "k", "v", "PXAT", "1010000"}},
		{"PX", cmd("SET", "k", "v", "PX", "500"), []string{"SET", "k", "v", "PXAT", "1000500"}},
		{"EXAT", cmd("SET", "k", "v", "EXAT", "2000"), []string{"SET", "k", "v", "PXAT", "2000000"}},
		{"PXAT", cmd("SET", "k", "v", "PXAT", "1234567"), []string{"SET", "k", "v", "PXAT", "1234567"}},
		{"lowercase option", cmd("set", "k", "v", "ex", "1"), []string{"SET", "k", "v", "PXAT", "1001000"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := store.NewStoreWithClock(func() time.Time { return start })
			got := handleSet(tt.cmd.Array[1:], io.Discard, s)

			if !slices.Equal(got, tt.want) {
				t.Errorf("logged %q; want %q", got, tt.want)
			}
		})
	}
}

func TestReplayKeepsOriginalExpiry(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.aof")
	start := time.UnixMilli(1_000_000)

	log, err := aof.Open(path, aof.SyncNo)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	srv1 := newServer(store.NewStoreWithClock(func() time.Time { return start }), log)
	srv1.handleCommand(&client{}, cmd("SET", "k", "v", "PX", "5000"), io.Discard)
	if err := log.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// restart the server at the given time.
	replayAt := func(now time.Time) *server {
		t.Helper()
		l, err := aof.Open(path, aof.SyncNo)
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		defer l.Close()

		srv := newTestServer(store.NewStoreWithClock(func() time.Time { return now }))
		if err := srv.replay(l); err != nil {
			t.Fatalf("Load: %v", err)
		}
		return srv
	}

	if got := run(replayAt(start.Add(4*time.Second)), cmd("PTTL", "k")); got != ":1000\r\n" {
		t.Errorf("restart after 4s: PTTL = %q; want \":1000\\r\\n\"", got)
	}
	if got := run(replayAt(start.Add(6*time.Second)), cmd("GET", "k")); got != "$-1\r\n" {
		t.Errorf("restart after 6s: GET = %q; want nil", got)
	}
}

// replay loads the AOF at path into a new server (real clock).
func replay(t *testing.T, path string) *server {
	t.Helper()
	l, err := aof.Open(path, aof.SyncNo)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer l.Close()

	srv := newTestServer(store.NewStore())
	if err := srv.replay(l); err != nil {
		t.Fatalf("Load: %v", err)
	}
	return srv
}

// Replay must never append to the AOF, even when the server has one attached,
// or every restart would duplicate the whole log.
func TestReplayDoesNotAppend(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.aof")
	log, err := aof.Open(path, aof.SyncNo)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	srv1 := newServer(store.NewStore(), log)
	for _, c := range []resp.Value{
		cmd("SET", "k", "v"),
		cmd("RPUSH", "l", "a", "b"),
		cmd("INCR", "n"),
		cmd("LPOP", "l"),
	} {
		srv1.handleCommand(&client{}, c, io.Discard)
	}
	if err := log.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	log2, err := aof.Open(path, aof.SyncNo)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	srv2 := newServer(store.NewStore(), log2) // real AOF attached
	if err := srv2.replay(log2); err != nil {
		t.Fatalf("Load: %v", err)
	}
	if err := log2.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before, after) {
		t.Errorf("AOF changed during replay: %d bytes before, %d after", len(before), len(after))
	}
	// sanity check that replay actually ran
	if got := run(srv2, cmd("GET", "k")); got != "$1\r\nv\r\n" {
		t.Errorf("GET k after replay = %q; want \"$1\\r\\nv\\r\\n\"", got)
	}
}

func TestLogOrderMatchesStore(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.aof")
	log, err := aof.Open(path, aof.SyncNo)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	srv1 := newServer(store.NewStore(), log)
	var wg sync.WaitGroup
	for i := range 200 {
		wg.Go(func() {
			srv1.handleCommand(&client{}, cmd("RPUSH", "l", strconv.Itoa(i)), io.Discard)
		})
	}
	wg.Wait()
	if err := log.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	want := run(srv1, cmd("LRANGE", "l", "0", "-1"))
	if got := run(replay(t, path), cmd("LRANGE", "l", "0", "-1")); got != want {
		t.Fatal("replayed list order differs from the live store")
	}
}

func TestPipelinedRepliesAreDurable(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.aof")
	log, err := aof.Open(path, aof.SyncNo)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer log.Close()
	srv := newServer(store.NewStore(), log)

	ln, err := net.Listen("tcp", "127.0.0.1:0") // port 0 = any free port
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	defer ln.Close()
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		srv.handleConnection(conn)
	}()

	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer conn.Close()

	// Three commands in a single write, the way a pipelining client sends them.
	req := "*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\n1\r\n" +
		"*3\r\n$3\r\nSET\r\n$1\r\nb\r\n$1\r\n2\r\n" +
		"*2\r\n$3\r\nGET\r\n$1\r\na\r\n"
	if _, err := conn.Write([]byte(req)); err != nil {
		t.Fatalf("Write: %v", err)
	}

	want := "+OK\r\n+OK\r\n$1\r\n1\r\n"
	got := make([]byte, len(want))
	conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := io.ReadFull(conn, got); err != nil {
		t.Fatalf("reading replies: %v", err)
	}
	if string(got) != want {
		t.Fatalf("replies = %q; want %q", got, want)
	}

	// The replies have arrived, so both SETs must already be in the file.
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if n := strings.Count(string(data), "SET"); n != 2 {
		t.Errorf("file has %d SET entries after replies were sent; want 2", n)
	}
}

// startTestServer serves a fresh store and AOF on a free local port.
func startTestServer(t *testing.T) (srv *server, ln net.Listener, log *aof.AOF, path string) {
	t.Helper()
	path = filepath.Join(t.TempDir(), "test.aof")
	log, err := aof.Open(path, aof.SyncNo)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { log.Close() })

	ln, err = net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	srv = newServer(store.NewStore(), log)
	go srv.serve(ln)
	return srv, ln, log, path
}

// testClient is one TCP client connection that speaks RESP.
type testClient struct {
	t    *testing.T
	conn net.Conn
	r    *bufio.Reader
}

func dial(t *testing.T, ln net.Listener) *testClient {
	t.Helper()
	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	t.Cleanup(func() { conn.Close() })
	return &testClient{t: t, conn: conn, r: bufio.NewReader(conn)}
}

func (c *testClient) send(parts ...string) {
	c.t.Helper()
	if err := resp.WriteArray(c.conn, parts); err != nil {
		c.t.Fatalf("send %v: %v", parts, err)
	}
}

// reply reads one reply and returns its string form (simple, bulk, or error).
func (c *testClient) reply() string {
	c.t.Helper()
	c.conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	v, err := resp.ReadValue(c.r)
	if err != nil {
		c.t.Fatalf("reading reply: %v", err)
	}
	return v.Str
}

// An idle client must not hold up shutdown, and it sees the connection close.
func TestShutdownClosesIdleConnections(t *testing.T) {
	srv, ln, _, _ := startTestServer(t)
	c := dial(t, ln)
	c.send("PING")
	if got := c.reply(); got != "PONG" {
		t.Fatalf("PING = %q; want PONG", got)
	}

	start := time.Now()
	if forced := srv.shutdown(ln, 5*time.Second); forced != 0 {
		t.Errorf("shutdown force-closed %d connections; want 0", forced)
	}
	if took := time.Since(start); took > time.Second {
		t.Errorf("shutdown took %v with only an idle client; want well under the 5s timeout", took)
	}

	c.conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := c.r.ReadByte(); !errors.Is(err, io.EOF) {
		t.Errorf("idle client read after shutdown: err = %v; want io.EOF", err)
	}

	// New clients are refused once shutdown has run.
	if conn, err := net.Dial("tcp", ln.Addr().String()); err == nil {
		conn.Close()
		t.Error("Dial succeeded after shutdown; want the listener closed")
	}
}

// A command already running when shutdown starts finishes, its reply is
// sent, and its write is in the AOF.
func TestShutdownFinishesInFlightCommand(t *testing.T) {
	srv, ln, log, path := startTestServer(t)
	c := dial(t, ln)

	// Holding writeMu parks the server's handler for SET mid-command.
	srv.writeMu.Lock()
	unlock := sync.OnceFunc(srv.writeMu.Unlock)
	defer unlock()

	c.send("SET", "k", "v")
	time.Sleep(100 * time.Millisecond) // let the server read the SET and block on writeMu

	done := make(chan int, 1)
	go func() { done <- srv.shutdown(ln, 5*time.Second) }()

	select {
	case <-done:
		t.Fatal("shutdown finished while a command was still in flight")
	case <-time.After(100 * time.Millisecond):
	}

	unlock()
	if got := c.reply(); got != "OK" {
		t.Fatalf("in-flight SET reply = %q; want OK", got)
	}
	select {
	case forced := <-done:
		if forced != 0 {
			t.Errorf("shutdown force-closed %d connections; want 0", forced)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("shutdown did not finish after the in-flight command completed")
	}

	if err := log.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := run(replay(t, path), cmd("GET", "k")); got != "$1\r\nv\r\n" {
		t.Errorf("GET k after restart = %q; want the in-flight write", got)
	}
}

// A client that never reads its replies blocks the server's writes; shutdown
// must give up on it after the timeout instead of hanging.
func TestShutdownTimesOutOnHungClient(t *testing.T) {
	srv, ln, _, _ := startTestServer(t)
	c := dial(t, ln)

	c.send("SET", "big", strings.Repeat("x", 1<<20))
	if got := c.reply(); got != "OK" {
		t.Fatalf("SET = %q; want OK", got)
	}
	// 64 MB of replies, far more than the socket buffers hold, and never read.
	for range 64 {
		c.send("GET", "big")
	}
	time.Sleep(200 * time.Millisecond) // let the server fill the buffers and block

	start := time.Now()
	forced := srv.shutdown(ln, 200*time.Millisecond)
	if took := time.Since(start); took > 2*time.Second {
		t.Errorf("shutdown took %v; want about the 200ms timeout", took)
	}
	if forced != 1 {
		t.Errorf("shutdown force-closed %d connections; want 1 (the hung client)", forced)
	}
}

// runAll sends commands in order from one client and returns every reply.
func runAll(srv *server, cmds ...resp.Value) []string {
	cl := &client{}
	replies := make([]string, len(cmds))
	for i, c := range cmds {
		var buf bytes.Buffer
		srv.handleCommand(cl, c, &buf)
		replies[i] = buf.String()
	}
	return replies
}

func TestTransactions(t *testing.T) {
	const (
		ok        = "+OK\r\n"
		queued    = "+QUEUED\r\n"
		execAbort = "-EXECABORT Transaction discarded because of previous errors.\r\n"
		wrongType = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
		null      = "$-1\r\n"
	)

	tests := []struct {
		name string
		cmds []resp.Value
		want []string
	}{
		{"exec runs the queue in order",
			[]resp.Value{cmd("MULTI"), cmd("SET", "a", "1"), cmd("INCR", "a"), cmd("GET", "a"), cmd("EXEC")},
			[]string{ok, queued, queued, queued, "*3\r\n+OK\r\n:2\r\n$1\r\n2\r\n"}},
		{"lowercase", []resp.Value{cmd("multi"), cmd("set", "a", "1"), cmd("exec")},
			[]string{ok, queued, "*1\r\n+OK\r\n"}},
		{"empty transaction", []resp.Value{cmd("MULTI"), cmd("EXEC")}, []string{ok, "*0\r\n"}},
		{"nothing runs before exec", []resp.Value{cmd("MULTI"), cmd("SET", "a", "1"), cmd("DISCARD"), cmd("GET", "a")},
			[]string{ok, queued, ok, null}},

		// errors before running: reported at once, and EXEC aborts
		{"nested multi is an error but doesn't abort",
			[]resp.Value{cmd("MULTI"), cmd("MULTI"), cmd("SET", "a", "1"), cmd("EXEC")},
			[]string{ok, "-ERR MULTI calls can not be nested\r\n", queued, "*1\r\n+OK\r\n"}},
		{"unknown command aborts",
			[]resp.Value{cmd("MULTI"), cmd("SET", "a", "1"), cmd("FOO"), cmd("EXEC"), cmd("GET", "a")},
			[]string{ok, queued, "-ERR unknown command 'FOO'\r\n", execAbort, null}},
		{"wrong arg count aborts",
			[]resp.Value{cmd("MULTI"), cmd("SET", "a", "1"), cmd("GET"), cmd("EXEC"), cmd("GET", "a")},
			[]string{ok, queued, "-ERR wrong number of arguments for 'get' command\r\n", execAbort, null}},
		{"exec with args inside multi aborts on the spot",
			[]resp.Value{cmd("MULTI"), cmd("SET", "a", "1"), cmd("EXEC", "x"), cmd("EXEC"), cmd("GET", "a")},
			[]string{ok, queued, "-EXECABORT Transaction discarded because of: wrong number of arguments for 'exec' command\r\n",
				"-ERR EXEC without MULTI\r\n", null}},
		{"discard with args inside multi aborts at exec",
			[]resp.Value{cmd("MULTI"), cmd("DISCARD", "x"), cmd("EXEC")},
			[]string{ok, "-ERR wrong number of arguments for 'discard' command\r\n", execAbort}},
		{"multi with args outside a transaction",
			[]resp.Value{cmd("MULTI", "x"), cmd("EXEC")},
			[]string{"-ERR wrong number of arguments for 'multi' command\r\n", "-ERR EXEC without MULTI\r\n"}},

		// errors while running: just that command's slot
		{"runtime errors don't stop the others",
			[]resp.Value{cmd("SET", "s", "str"), cmd("MULTI"), cmd("SET", "a", "1"), cmd("LPUSH", "s", "x"), cmd("INCR", "s"), cmd("GET", "a"), cmd("EXEC")},
			[]string{ok, ok, queued, queued, queued, queued,
				"*4\r\n+OK\r\n" + wrongType + "-ERR value is not an integer or out of range\r\n$1\r\n1\r\n"}},
		{"ping with too many args fails only when run",
			[]resp.Value{cmd("MULTI"), cmd("PING", "a", "b"), cmd("EXEC")},
			[]string{ok, queued, "*1\r\n-ERR wrong number of arguments for 'ping' command\r\n"}},

		// EXEC / DISCARD outside a transaction, and the state afterwards
		{"exec without multi", []resp.Value{cmd("EXEC")}, []string{"-ERR EXEC without MULTI\r\n"}},
		{"discard without multi", []resp.Value{cmd("DISCARD")}, []string{"-ERR DISCARD without MULTI\r\n"}},
		{"back to normal after exec", []resp.Value{cmd("MULTI"), cmd("EXEC"), cmd("SET", "a", "1"), cmd("EXEC")},
			[]string{ok, "*0\r\n", ok, "-ERR EXEC without MULTI\r\n"}},
		{"back to normal after execabort", []resp.Value{cmd("MULTI"), cmd("FOO"), cmd("EXEC"), cmd("SET", "a", "1")},
			[]string{ok, "-ERR unknown command 'FOO'\r\n", execAbort, ok}},
		{"discard clears a failed transaction",
			[]resp.Value{cmd("MULTI"), cmd("FOO"), cmd("DISCARD"), cmd("MULTI"), cmd("SET", "a", "1"), cmd("EXEC")},
			[]string{ok, "-ERR unknown command 'FOO'\r\n", ok, ok, queued, "*1\r\n+OK\r\n"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := runAll(newTestServer(store.NewStore()), tt.cmds...)
			if !slices.Equal(got, tt.want) {
				for i := range tt.want {
					if i >= len(got) || got[i] != tt.want[i] {
						t.Errorf("reply %d to %v = %q; want %q", i, tt.cmds[i].Array[0].Str, got[i], tt.want[i])
					}
				}
			}
		})
	}
}

// Transactions are isolated: no other client's command, read or write, runs
// in the middle of one.
func TestTransactionsAreIsolated(t *testing.T) {
	srv := newTestServer(store.NewStore())
	run(srv, cmd("SET", "a", "0"), cmd("SET", "b", "0"))

	// parseInts reads replies like "$1\r\n5\r\n" (or an EXEC array of them).
	parseInts := func(reply string) []int {
		v, err := resp.ReadValue(bufio.NewReader(strings.NewReader(reply)))
		if err != nil {
			t.Errorf("bad reply %q: %v", reply, err)
			return nil
		}
		vals := []resp.Value{v}
		if v.Typ == '*' {
			vals = v.Array
		}
		var out []int
		for _, x := range vals {
			n, _ := strconv.Atoi(x.Str)
			out = append(out, n)
		}
		return out
	}

	const rounds = 3000
	var done atomic.Bool
	var wg sync.WaitGroup

	wg.Go(func() {
		defer done.Store(true)
		for n := 1; n <= rounds; n++ {
			s := strconv.Itoa(n)
			run(srv, cmd("MULTI"), cmd("SET", "a", s), cmd("SET", "b", s), cmd("EXEC"))
		}
	})

	// Plain GETs: the writer sets a before b, so if a read of a sees round n,
	// a later read of b must see n or newer. Seeing an older b means the reads
	// landed in the middle of a transaction.
	for range 2 {
		wg.Go(func() {
			for !done.Load() {
				a := parseInts(run(srv, cmd("GET", "a")))
				b := parseInts(run(srv, cmd("GET", "b")))
				if len(a) == 1 && len(b) == 1 && b[0] < a[0] {
					t.Errorf("read a=%d then b=%d: saw half of a transaction", a[0], b[0])
					return
				}
			}
		})
	}

	// Reads inside a transaction see a consistent snapshot.
	for range 2 {
		wg.Go(func() {
			for !done.Load() {
				got := parseInts(run(srv, cmd("MULTI"), cmd("GET", "a"), cmd("GET", "b"), cmd("EXEC")))
				if len(got) != 2 || got[0] != got[1] {
					t.Errorf("MULTI GET a GET b EXEC = %v; want equal values", got)
					return
				}
			}
		})
	}
	wg.Wait()
}

// A transaction's writes are logged together, wrapped in MULTI/EXEC, even
// with other clients writing at the same time, and replay rebuilds the same
// data. Transactions that change nothing log nothing.
func TestTransactionsInAOF(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.aof")
	log, err := aof.Open(path, aof.SyncNo)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	srv := newServer(store.NewStore(), log)

	run(srv, cmd("MULTI"), cmd("GET", "a"), cmd("DEL", "missing"), cmd("EXEC")) // read-only: no markers

	var wg sync.WaitGroup
	for i := range 50 {
		wg.Go(func() {
			s := strconv.Itoa(i)
			run(srv, cmd("MULTI"), cmd("RPUSH", "l", s+"a"), cmd("RPUSH", "l", s+"b"), cmd("EXEC"))
		})
		wg.Go(func() { run(srv, cmd("RPUSH", "l", "solo")) })
	}
	wg.Wait()

	// In the live list, each transaction's two pushes must be adjacent.
	checkPairs := func(where, lrange string) {
		v, err := resp.ReadValue(bufio.NewReader(strings.NewReader(lrange)))
		if err != nil {
			t.Fatalf("%s: bad LRANGE reply: %v", where, err)
		}
		for i, x := range v.Array {
			if strings.HasSuffix(x.Str, "a") && (i+1 >= len(v.Array) || v.Array[i+1].Str != strings.TrimSuffix(x.Str, "a")+"b") {
				t.Fatalf("%s: %q is not followed by its partner; a transaction was interleaved", where, x.Str)
			}
		}
		if len(v.Array) != 150 {
			t.Fatalf("%s: list has %d items; want 150", where, len(v.Array))
		}
	}
	live := run(srv, cmd("LRANGE", "l", "0", "-1"))
	checkPairs("live", live)

	if err := log.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if m, e := strings.Count(string(data), "MULTI"), strings.Count(string(data), "EXEC"); m != 50 || e != 50 {
		t.Errorf("AOF has %d MULTI and %d EXEC markers; want 50 each (none for the read-only transaction)", m, e)
	}

	replayed := run(replay(t, path), cmd("LRANGE", "l", "0", "-1"))
	checkPairs("replayed", replayed)
	if replayed != live {
		t.Error("replayed list differs from the live one")
	}
}

// A client that stops reading must not stall other clients: replies are
// copied to the socket only after the command lock is released.
func TestSlowReaderDoesNotBlockOthers(t *testing.T) {
	_, ln, _, _ := startTestServer(t)
	slow := dial(t, ln)
	slow.send("SET", "big", strings.Repeat("x", 1<<20))
	if got := slow.reply(); got != "OK" {
		t.Fatalf("SET = %q; want OK", got)
	}
	for range 64 { // 64 MB of replies it will never read
		slow.send("GET", "big")
	}
	time.Sleep(200 * time.Millisecond) // let the server block writing to it

	other := dial(t, ln)
	other.send("SET", "k", "v")
	if got := other.reply(); got != "OK" { // reply() fails the test after 2s
		t.Fatalf("SET from another client = %q; want OK", got)
	}
}
