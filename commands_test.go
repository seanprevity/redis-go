package main

import (
	"bytes"
	"testing"
	"time"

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
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var buf bytes.Buffer
			handleCommand(tt.cmd, &buf, store.NewStore())

			if got := buf.String(); got != tt.want {
				t.Errorf("reply = %q; want %q", got, tt.want)
			}
		})
	}
}

// run sends commands in order to one store and returns the last reply.
func run(s *store.Store, cmds ...resp.Value) string {
	var buf bytes.Buffer
	for _, c := range cmds {
		buf.Reset()
		handleCommand(c, &buf, s)
	}
	return buf.String()
}

func TestCommandSequences(t *testing.T) {
	tests := []struct {
		name string
		cmds []resp.Value
		want string
	}{
		{"get after set", []resp.Value{cmd("SET", "k", "v"), cmd("GET", "k")}, "$1\r\nv\r\n"},
		{"incr existing", []resp.Value{cmd("SET", "n", "5"), cmd("INCR", "n")}, ":6\r\n"},
		{"incr non-integer", []resp.Value{cmd("SET", "k", "abc"), cmd("INCR", "k")},
			"-ERR value is not an integer or out of range\r\n"},
		{"del counts existing only", []resp.Value{cmd("SET", "a", "1"), cmd("SET", "b", "2"), cmd("DEL", "a", "b", "c")}, ":2\r\n"},
		{"get after del", []resp.Value{cmd("SET", "k", "v"), cmd("DEL", "k"), cmd("GET", "k")}, "$-1\r\n"},
		{"exists counts duplicates", []resp.Value{cmd("SET", "a", "1"), cmd("EXISTS", "a", "a", "b")}, ":2\r\n"},
		{"ttl without expiry", []resp.Value{cmd("SET", "k", "v"), cmd("TTL", "k")}, ":-1\r\n"},
		{"ttl with expiry", []resp.Value{cmd("SET", "k", "v", "EX", "100"), cmd("TTL", "k")}, ":100\r\n"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := run(store.NewStore(), tt.cmds...); got != tt.want {
				t.Errorf("reply = %q; want %q", got, tt.want)
			}
		})
	}
}

func TestSetExpiryUnits(t *testing.T) {
	tests := []struct {
		name       string
		args       []string
		stillAlive time.Duration
		goneAfter  time.Duration
	}{
		{"EX is seconds", []string{"SET", "k", "v", "EX", "10"}, 9 * time.Second, 11 * time.Second},
		{"PX is milliseconds", []string{"SET", "k", "v", "PX", "500"}, 499 * time.Millisecond, 501 * time.Millisecond},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			start := time.Now()
			current := start
			s := store.NewStoreWithClock(func() time.Time { return current })

			var buf bytes.Buffer
			handleCommand(cmd(tt.args...), &buf, s)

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
