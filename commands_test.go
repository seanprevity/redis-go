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
