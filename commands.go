package main

import (
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/seanprevity/redis-go/resp"
	"github.com/seanprevity/redis-go/store"
)

type command struct {
	handler func(args []resp.Value, w io.Writer, s *store.Store) []string
	write   bool
}

var commandHandlers = map[string]command{
	"PING":   {handlePing, false},
	"ECHO":   {handleEcho, false},
	"SET":    {handleSet, true},
	"GET":    {handleGet, false},
	"DEL":    {handleDel, true},
	"EXISTS": {handleExists, false},
	"INCR":   {handleIncr, true},
	"DECR":   {handleDecr, true},
	"TTL":    {handleTTL, false},
	"PTTL":   {handlePTTL, false},
	"LPUSH":  {pushHandler("lpush", true), true},
	"RPUSH":  {pushHandler("rpush", false), true},
	"LPOP":   {popHandler("lpop", true), true},
	"RPOP":   {popHandler("rpop", false), true},
	"LLEN":   {handleLlen, false},
	"LRANGE": {handleLRange, false},
}

// converts command arguments to plain strings. Used for append to aof
func stringArgs(args []resp.Value) []string {
	out := make([]string, len(args))
	for i, a := range args {
		out[i] = a.Str
	}
	return out
}

func handlePing(args []resp.Value, w io.Writer, _ *store.Store) []string {
	switch len(args) {
	case 0:
		resp.WriteSimple(w, "PONG")
	case 1:
		resp.WriteBulk(w, args[0].Str)
	default:
		resp.WriteError(w, "ERR wrong number of arguments for 'ping' command")
	}
	return nil
}

func handleEcho(args []resp.Value, w io.Writer, _ *store.Store) []string {
	if len(args) != 1 {
		resp.WriteError(w, "ERR wrong number of arguments for 'echo' command")
		return nil
	}
	resp.WriteBulk(w, args[0].Str)
	return nil
}

func handleSet(args []resp.Value, w io.Writer, s *store.Store) []string {
	if len(args) < 2 {
		resp.WriteError(w, "ERR wrong number of arguments for 'set' command")
		return nil
	}

	key, value := args[0].Str, args[1].Str
	var exp store.Expiry
	hasExpiry := false

	// loop through all args and ensure they are valid, update TTL as you move
	for i := 2; i < len(args); i++ {
		opt := strings.ToUpper(args[i].Str)

		switch opt {
		case "EX", "PX", "EXAT", "PXAT":
			if hasExpiry || i+1 >= len(args) { // a second expiry option, or a missing number
				resp.WriteError(w, "ERR syntax error")
				return nil
			}
			n, err := strconv.ParseInt(args[i+1].Str, 10, 64)
			if err != nil {
				resp.WriteError(w, "ERR value is not an integer or out of range")
				return nil
			}
			if n <= 0 {
				resp.WriteError(w, "ERR invalid expire time in 'set' command")
				return nil
			}

			switch opt {
			case "EX":
				exp.TTL = time.Duration(n) * time.Second
			case "PX":
				exp.TTL = time.Duration(n) * time.Millisecond
			case "EXAT":
				exp.At = time.Unix(n, 0)
			case "PXAT":
				exp.At = time.UnixMilli(n)
			}
			hasExpiry = true
			i++
		default:
			resp.WriteError(w, "ERR syntax error")
			return nil
		}
	}

	expireAt := s.Set(key, value, exp)
	resp.WriteSimple(w, "OK")

	// log in one fixed form, with an absolute PXAT time.
	entry := []string{"SET", key, value}
	if !expireAt.IsZero() {
		entry = append(entry, "PXAT", strconv.FormatInt(expireAt.UnixMilli(), 10))
	}
	return entry
}

func handleGet(args []resp.Value, w io.Writer, s *store.Store) []string {
	if len(args) != 1 {
		resp.WriteError(w, "ERR wrong number of arguments for 'get' command")
		return nil
	}

	val, ok, err := s.Get(args[0].Str)
	if err != nil {
		resp.WriteError(w, err.Error())
		return nil
	}
	if !ok {
		resp.WriteNull(w)
		return nil
	}

	resp.WriteBulk(w, val)
	return nil
}

func handleDel(args []resp.Value, w io.Writer, s *store.Store) []string {
	if len(args) == 0 {
		resp.WriteError(w, "ERR wrong number of arguments for 'del' command")
		return nil
	}

	count := 0

	for _, key := range args {
		if removed := s.Remove(key.Str); removed {
			count++
		}
	}

	resp.WriteInteger(w, int64(count))
	if count > 0 {
		return append([]string{"DEL"}, stringArgs(args)...)
	}
	return nil
}

func handleExists(args []resp.Value, w io.Writer, s *store.Store) []string {
	if len(args) == 0 {
		resp.WriteError(w, "ERR wrong number of arguments for 'exists' command")
		return nil
	}
	exists := 0

	for _, key := range args {
		if s.Exists(key.Str) {
			exists++
		}
	}

	resp.WriteInteger(w, int64(exists))
	return nil
}

func handleIncr(args []resp.Value, w io.Writer, s *store.Store) []string {
	if len(args) != 1 {
		resp.WriteError(w, "ERR wrong number of arguments for 'incr' command")
		return nil
	}

	val, err := s.IncrBy(args[0].Str, 1)
	if err != nil {
		resp.WriteError(w, err.Error())
		return nil
	}
	resp.WriteInteger(w, val)
	return append([]string{"INCR"}, stringArgs(args)...)
}

func handleDecr(args []resp.Value, w io.Writer, s *store.Store) []string {
	if len(args) != 1 {
		resp.WriteError(w, "ERR wrong number of arguments for 'decr' command")
		return nil
	}

	val, err := s.IncrBy(args[0].Str, -1)
	if err != nil {
		resp.WriteError(w, err.Error())
		return nil
	}
	resp.WriteInteger(w, val)
	return append([]string{"DECR"}, stringArgs(args)...)
}

func writeTTL(w io.Writer, s *store.Store, key string, unit time.Duration) {
	remaining, hasTTL, exists := s.TTL(key)

	switch {
	case !exists:
		resp.WriteInteger(w, -2)
	case !hasTTL:
		resp.WriteInteger(w, -1)
	default:
		resp.WriteInteger(w, int64(remaining.Round(unit)/unit))
	}
}

func handleTTL(args []resp.Value, w io.Writer, s *store.Store) []string {
	if len(args) != 1 {
		resp.WriteError(w, "ERR wrong number of arguments for 'ttl' command")
		return nil
	}
	writeTTL(w, s, args[0].Str, time.Second)
	return nil
}

func handlePTTL(args []resp.Value, w io.Writer, s *store.Store) []string {
	if len(args) != 1 {
		resp.WriteError(w, "ERR wrong number of arguments for 'pttl' command")
		return nil
	}
	writeTTL(w, s, args[0].Str, time.Millisecond)
	return nil
}

func push(args []resp.Value, w io.Writer, s *store.Store, name string, left bool) []string {
	if len(args) < 2 {
		resp.WriteError(w, "ERR wrong number of arguments for '"+name+"' command")
		return nil
	}
	key := args[0].Str
	values := stringArgs(args[1:])

	n, err := s.Push(key, values, left)
	if err != nil {
		resp.WriteError(w, err.Error())
		return nil
	}
	resp.WriteInteger(w, int64(n))
	return append([]string{strings.ToUpper(name)}, stringArgs(args)...)
}

func pushHandler(name string, left bool) func([]resp.Value, io.Writer, *store.Store) []string {
	return func(args []resp.Value, w io.Writer, s *store.Store) []string {
		return push(args, w, s, name, left)
	}
}

func pop(args []resp.Value, w io.Writer, s *store.Store, name string, left bool) []string {
	if len(args) != 1 {
		resp.WriteError(w, "ERR wrong number of arguments for '"+name+"' command")
		return nil
	}
	str, exists, err := s.Pop(args[0].Str, left)
	if err != nil {
		resp.WriteError(w, err.Error())
		return nil
	}
	if !exists {
		resp.WriteNull(w)
		return nil
	}
	resp.WriteBulk(w, str)
	return append([]string{strings.ToUpper(name)}, stringArgs(args)...)
}

func popHandler(name string, left bool) func([]resp.Value, io.Writer, *store.Store) []string {
	return func(args []resp.Value, w io.Writer, s *store.Store) []string {
		return pop(args, w, s, name, left)
	}
}

func handleLlen(args []resp.Value, w io.Writer, s *store.Store) []string {
	if len(args) != 1 {
		resp.WriteError(w, "ERR wrong number of arguments for 'llen' command")
		return nil
	}

	n, err := s.Len(args[0].Str)
	if err != nil {
		resp.WriteError(w, err.Error())
		return nil
	}
	resp.WriteInteger(w, int64(n))
	return nil
}

func handleLRange(args []resp.Value, w io.Writer, s *store.Store) []string {
	if len(args) != 3 {
		resp.WriteError(w, "ERR wrong number of arguments for 'lrange' command")
		return nil
	}

	start, err := strconv.Atoi(args[1].Str)
	if err != nil {
		resp.WriteError(w, "ERR value is not an integer or out of range")
		return nil
	}
	stop, err := strconv.Atoi(args[2].Str)
	if err != nil {
		resp.WriteError(w, "ERR value is not an integer or out of range")
		return nil
	}

	list, err := s.Range(args[0].Str, start, stop)
	if err != nil {
		resp.WriteError(w, err.Error())
		return nil
	}
	resp.WriteArray(w, list)
	return nil
}

// handleCommand runs a client command, writes its reply to w, and appends
// write commands to the AOF. It returns the AOF position to wait on before
// the reply may be sent, or 0 if nothing was logged.
func (srv *server) handleCommand(v resp.Value, w io.Writer) int64 {
	return srv.execute(v, w, true)
}

// replayCommand runs a command loaded from the AOF. It never appends to the
// AOF and discards the reply.
func (srv *server) replayCommand(v resp.Value) {
	srv.execute(v, io.Discard, false)
}

func (srv *server) execute(v resp.Value, w io.Writer, logWrites bool) int64 {
	if v.Typ != '*' || len(v.Array) == 0 {
		resp.WriteError(w, "ERR expected array of bulk strings")
		return 0
	}

	cmd := strings.ToUpper(v.Array[0].Str)
	args := v.Array[1:]

	c, ok := commandHandlers[cmd]
	if !ok {
		resp.WriteError(w, fmt.Sprintf("ERR unknown command '%s'", v.Array[0].Str))
		return 0
	}

	if c.write {
		srv.writeMu.Lock()
		defer srv.writeMu.Unlock()
	}

	if entry := c.handler(args, w, srv.store); entry != nil && logWrites && srv.aof != nil {
		v, err := srv.aof.Append(entry)
		if err != nil {
			fmt.Printf("aof append failed: %v\n", err)
		}
		return v
	}
	return 0
}
