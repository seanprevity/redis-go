package main

import (
	"bytes"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/seanprevity/redis-go/aof"
	"github.com/seanprevity/redis-go/resp"
	"github.com/seanprevity/redis-go/store"
)

type command struct {
	// handler runs the command, arity checked already.
	// nil for MULTI/EXEC/DISCARD
	handler func(args []resp.Value, w io.Writer, s *store.Store) []string
	// N means exactly N, -N means at least N.
	arity int
	write bool
}

var commandHandlers = map[string]command{
	"PING":    {handlePing, -1, false},
	"ECHO":    {handleEcho, 2, false},
	"SET":     {handleSet, -3, true},
	"GET":     {handleGet, 2, false},
	"DEL":     {handleDel, -2, true},
	"EXISTS":  {handleExists, -2, false},
	"INCR":    {handleIncr, 2, true},
	"DECR":    {handleDecr, 2, true},
	"TTL":     {handleTTL, 2, false},
	"PTTL":    {handlePTTL, 2, false},
	"LPUSH":   {pushHandler("lpush", true), -3, true},
	"RPUSH":   {pushHandler("rpush", false), -3, true},
	"LPOP":    {popHandler("lpop", true), 2, true},
	"RPOP":    {popHandler("rpop", false), 2, true},
	"LLEN":    {handleLlen, 2, false},
	"LRANGE":  {handleLRange, 4, false},
	"MULTI":   {nil, 1, false},
	"EXEC":    {nil, 1, false},
	"DISCARD": {nil, 1, false},
}

func (c command) arityOK(n int) bool {
	if c.arity >= 0 {
		return n == c.arity
	}
	return n >= -c.arity
}

// client is one connection's state.
type client struct {
	inMulti bool
	failed  bool        // a command was rejected while queuing; EXEC will abort
	queue   []queuedCmd // validated commands waiting for EXEC

	// out collects a reply while writeMu is held. It is copied to the
	// connection only after the lock is released, so a client that stops
	// reading (and blocks our socket writes) can't stall other clients.
	out bytes.Buffer
}

// flushOut copies the reply in cl.out to w and empties it.
func (cl *client) flushOut(w io.Writer) {
	w.Write(cl.out.Bytes())
	if cl.out.Cap() > 64*1024 {
		cl.out = bytes.Buffer{} // don't keep a huge reply's memory per connection
	} else {
		cl.out.Reset()
	}
}

type queuedCmd struct {
	cmd  command
	args []resp.Value
}

// reject replies with an error for a command that was refused before running.
func (cl *client) reject(w io.Writer, msg string) {
	resp.WriteError(w, msg)
	if cl.inMulti {
		cl.failed = true
	}
}

func wrongArgsError(name string) string {
	return "ERR wrong number of arguments for '" + strings.ToLower(name) + "' command"
}

// unknownCommandError: the name is cut to 128 bytes; the arguments, each
// quoted and followed by a space, share a 128-byte budget.
func unknownCommandError(name string, args []resp.Value) string {
	const limit = 128
	msg := "ERR unknown command '" + truncate(name, limit) + "'"
	if len(args) > 0 {
		var b strings.Builder
		for _, a := range args {
			if b.Len() >= limit {
				break
			}
			budget := limit - b.Len()
			b.WriteByte('\'')
			b.WriteString(truncate(a.Str, budget))
			b.WriteString("' ")
		}
		msg += ", with args beginning with: " + b.String()
	}
	return strings.NewReplacer("\r", " ", "\n", " ").Replace(msg)
}

// truncate cuts s to at most n bytes.
func truncate(s string, n int) string {
	if len(s) > n {
		return s[:n]
	}
	return s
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
		// arity can't express "at most 1", so PING checks its own maximum
		resp.WriteError(w, wrongArgsError("ping"))
	}
	return nil
}

func handleEcho(args []resp.Value, w io.Writer, _ *store.Store) []string {
	resp.WriteBulk(w, args[0].Str)
	return nil
}

func handleSet(args []resp.Value, w io.Writer, s *store.Store) []string {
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
	val, err := s.IncrBy(args[0].Str, 1)
	if err != nil {
		resp.WriteError(w, err.Error())
		return nil
	}
	resp.WriteInteger(w, val)
	return append([]string{"INCR"}, stringArgs(args)...)
}

func handleDecr(args []resp.Value, w io.Writer, s *store.Store) []string {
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
	writeTTL(w, s, args[0].Str, time.Second)
	return nil
}

func handlePTTL(args []resp.Value, w io.Writer, s *store.Store) []string {
	writeTTL(w, s, args[0].Str, time.Millisecond)
	return nil
}

func push(args []resp.Value, w io.Writer, s *store.Store, name string, left bool) []string {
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
	n, err := s.Len(args[0].Str)
	if err != nil {
		resp.WriteError(w, err.Error())
		return nil
	}
	resp.WriteInteger(w, int64(n))
	return nil
}

func handleLRange(args []resp.Value, w io.Writer, s *store.Store) []string {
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

// handleCommand runs one command from cl, writes its reply to w, and appends
// write commands to the AOF. It returns the AOF position to wait on before
// the reply may be sent, or 0 if nothing was logged.
func (srv *server) handleCommand(cl *client, v resp.Value, w io.Writer) int64 {
	return srv.execute(cl, v, w, true)
}

// replay loads the AOF into the store. One client replays the whole file, so
// MULTI ... EXEC entries run as transactions. Replay never appends to the AOF.
func (srv *server) replay(log *aof.AOF) error {
	cl := &client{}
	return log.Load(func(v resp.Value) {
		srv.execute(cl, v, io.Discard, false)
	})
}

func (srv *server) execute(cl *client, v resp.Value, w io.Writer, logWrites bool) int64 {
	if v.Typ != '*' || len(v.Array) == 0 {
		cl.reject(w, "ERR expected array of bulk strings")
		return 0
	}

	name := strings.ToUpper(v.Array[0].Str)
	args := v.Array[1:]

	c, ok := commandHandlers[name]
	if !ok {
		cl.reject(w, unknownCommandError(v.Array[0].Str, args))
		return 0
	}
	if !c.arityOK(len(v.Array)) {
		if name == "EXEC" && cl.inMulti {
			*cl = client{}
			resp.WriteError(w, "EXECABORT Transaction discarded because of: "+strings.TrimPrefix(wrongArgsError(name), "ERR "))
			return 0
		}
		cl.reject(w, wrongArgsError(name))
		return 0
	}

	switch name {
	case "MULTI":
		if cl.inMulti {
			resp.WriteError(w, "ERR MULTI calls can not be nested")
			return 0
		}
		cl.inMulti = true
		resp.WriteSimple(w, "OK")
		return 0
	case "DISCARD":
		if !cl.inMulti {
			resp.WriteError(w, "ERR DISCARD without MULTI")
			return 0
		}
		*cl = client{}
		resp.WriteSimple(w, "OK")
		return 0
	case "EXEC":
		return srv.exec(cl, w, logWrites)
	}

	if cl.inMulti {
		cl.queue = append(cl.queue, queuedCmd{c, args})
		resp.WriteSimple(w, "QUEUED")
		return 0
	}

	var pos int64
	func() {
		// Reads share the lock; writes and EXEC hold it alone, so no read
		// can land in the middle of a transaction.
		if c.write {
			srv.writeMu.Lock()
			defer srv.writeMu.Unlock()
		} else {
			srv.writeMu.RLock()
			defer srv.writeMu.RUnlock()
		}
		if entry := c.handler(args, &cl.out, srv.store); entry != nil && logWrites {
			pos = srv.appendLog(entry)
		}
	}()
	cl.flushOut(w)
	return pos
}

// exec runs cl's queued commands as one unit. It holds writeMu for
// the whole queue, so other clients see all or nothing.
func (srv *server) exec(cl *client, w io.Writer, logWrites bool) int64 {
	if !cl.inMulti {
		resp.WriteError(w, "ERR EXEC without MULTI")
		return 0
	}
	queue, failed := cl.queue, cl.failed
	*cl = client{}

	if failed {
		resp.WriteError(w, "EXECABORT Transaction discarded because of previous errors.")
		return 0
	}

	// Every handler writes exactly one reply, so the array length is known.
	resp.WriteArrayHeader(&cl.out, len(queue))

	var pos int64
	func() {
		srv.writeMu.Lock()
		defer srv.writeMu.Unlock()

		var entries [][]string
		for _, q := range queue {
			if entry := q.cmd.handler(q.args, &cl.out, srv.store); entry != nil {
				entries = append(entries, entry)
			}
		}
		if len(entries) == 0 || !logWrites {
			return
		}
		srv.appendLog([]string{"MULTI"})
		for _, e := range entries {
			srv.appendLog(e)
		}
		pos = srv.appendLog([]string{"EXEC"})
	}()
	cl.flushOut(w)
	return pos
}

// appendLog adds entry to the AOF and returns its end position.
func (srv *server) appendLog(entry []string) int64 {
	if srv.aof == nil {
		return 0
	}
	pos, err := srv.aof.Append(entry)
	if err != nil {
		fmt.Printf("aof append failed: %v\n", err)
	}
	return pos
}
