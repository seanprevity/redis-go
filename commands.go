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

var commandHandlers = map[string]func([]resp.Value, io.Writer, *store.Store){
	"PING":   handlePing,
	"ECHO":   handleEcho,
	"SET":    handleSet,
	"GET":    handleGet,
	"DEL":    handleDel,
	"EXISTS": handleExists,
	"INCR":   handleIncr,
	"DECR":   handleDecr,
	"TTL":    handleTTL,
	"PTTL":   handlePTTL,
	"LPUSH":  pushHandler("lpush", true),
	"RPUSH":  pushHandler("rpush", false),
	"LPOP":   popHandler("lpop", true),
	"RPOP":   popHandler("rpop", false),
	"LLEN":   handleLlen,
	"LRANGE": handleLRange,
}

func handlePing(args []resp.Value, w io.Writer, _ *store.Store) {
	switch len(args) {
	case 0:
		resp.WriteSimple(w, "PONG")
	case 1:
		resp.WriteBulk(w, args[0].Str)
	default:
		resp.WriteError(w, "ERR wrong number of arguments for 'ping' command")
	}
}

func handleEcho(args []resp.Value, w io.Writer, _ *store.Store) {
	if len(args) != 1 {
		resp.WriteError(w, "ERR wrong number of arguments for 'echo' command")
		return
	}
	resp.WriteBulk(w, args[0].Str)
}

func handleSet(args []resp.Value, w io.Writer, s *store.Store) {
	if len(args) < 2 {
		resp.WriteError(w, "ERR wrong number of arguments for 'set' command")
		return
	}

	key, value := args[0].Str, args[1].Str
	var ttl time.Duration // defaults to zero which is no expiration

	// loop through all args and ensure they are valid, update TTL as you move
	for i := 2; i < len(args); i++ {
		opt := strings.ToUpper(args[i].Str)

		switch opt {
		case "EX", "PX":
			if ttl != 0 || i+1 >= len(args) {
				resp.WriteError(w, "ERR syntax error")
				return
			}

			n, err := strconv.Atoi(args[i+1].Str)
			if err != nil {
				resp.WriteError(w, "ERR value is not an integer or out of range")
				return
			}

			if n <= 0 {
				resp.WriteError(w, "ERR invalid expire time in 'set' command")
				return
			}

			unit := time.Second
			if opt == "PX" {
				unit = time.Millisecond
			}

			ttl = time.Duration(n) * unit
			i++
		default:
			resp.WriteError(w, "ERR syntax error")
			return
		}
	}

	s.Set(key, value, ttl)
	resp.WriteSimple(w, "OK")
}

func handleGet(args []resp.Value, w io.Writer, s *store.Store) {
	if len(args) != 1 {
		resp.WriteError(w, "ERR wrong number of arguments for 'get' command")
		return
	}

	val, ok, err := s.Get(args[0].Str)
	if err != nil {
		resp.WriteError(w, err.Error())
		return
	}
	if !ok {
		resp.WriteNull(w)
		return
	}

	resp.WriteBulk(w, val)
}

func handleDel(args []resp.Value, w io.Writer, s *store.Store) {
	if len(args) == 0 {
		resp.WriteError(w, "ERR wrong number of arguments for 'del' command")
		return
	}

	count := 0

	for _, key := range args {
		if removed := s.Remove(key.Str); removed {
			count++
		}
	}

	resp.WriteInteger(w, int64(count))
}

func handleExists(args []resp.Value, w io.Writer, s *store.Store) {
	if len(args) == 0 {
		resp.WriteError(w, "ERR wrong number of arguments for 'exists' command")
		return
	}
	exists := 0

	for _, key := range args {
		if s.Exists(key.Str) {
			exists++
		}
	}

	resp.WriteInteger(w, int64(exists))
}

func handleIncr(args []resp.Value, w io.Writer, s *store.Store) {
	if len(args) != 1 {
		resp.WriteError(w, "ERR wrong number of arguments for 'incr' command")
		return
	}

	val, err := s.IncrBy(args[0].Str, 1)
	if err != nil {
		resp.WriteError(w, err.Error())
		return
	}
	resp.WriteInteger(w, val)
}

func handleDecr(args []resp.Value, w io.Writer, s *store.Store) {
	if len(args) != 1 {
		resp.WriteError(w, "ERR wrong number of arguments for 'decr' command")
		return
	}

	val, err := s.IncrBy(args[0].Str, -1)
	if err != nil {
		resp.WriteError(w, err.Error())
		return
	}
	resp.WriteInteger(w, val)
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

func handleTTL(args []resp.Value, w io.Writer, s *store.Store) {
	if len(args) != 1 {
		resp.WriteError(w, "ERR wrong number of arguments for 'ttl' command")
		return
	}
	writeTTL(w, s, args[0].Str, time.Second)
}

func handlePTTL(args []resp.Value, w io.Writer, s *store.Store) {
	if len(args) != 1 {
		resp.WriteError(w, "ERR wrong number of arguments for 'pttl' command")
		return
	}
	writeTTL(w, s, args[0].Str, time.Millisecond)
}

func push(args []resp.Value, w io.Writer, s *store.Store, name string, left bool) {
	if len(args) < 2 {
		resp.WriteError(w, "ERR wrong number of arguments for '"+name+"' command")
		return
	}
	key, list := args[0].Str, args[1:]

	values := make([]string, len(list))
	for i, v := range list {
		values[i] = v.Str
	}

	n, err := s.Push(key, values, left)
	if err != nil {
		resp.WriteError(w, err.Error())
		return
	}
	resp.WriteInteger(w, int64(n))
}

func pushHandler(name string, left bool) func([]resp.Value, io.Writer, *store.Store) {
	return func(args []resp.Value, w io.Writer, s *store.Store) {
		push(args, w, s, name, left)
	}
}

func pop(args []resp.Value, w io.Writer, s *store.Store, name string, left bool) {
	if len(args) != 1 {
		resp.WriteError(w, "ERR wrong number of arguments for '"+name+"' command")
		return
	}
	str, exists, err := s.Pop(args[0].Str, left)
	if err != nil {
		resp.WriteError(w, err.Error())
		return
	}
	if !exists {
		resp.WriteNull(w)
		return
	}
	resp.WriteBulk(w, str)
}

func popHandler(name string, left bool) func([]resp.Value, io.Writer, *store.Store) {
	return func(args []resp.Value, w io.Writer, s *store.Store) {
		pop(args, w, s, name, left)
	}
}

func handleLlen(args []resp.Value, w io.Writer, s *store.Store) {
	if len(args) != 1 {
		resp.WriteError(w, "ERR wrong number of arguments for 'llen' command")
		return
	}

	n, err := s.Len(args[0].Str)
	if err != nil {
		resp.WriteError(w, err.Error())
		return
	}
	resp.WriteInteger(w, int64(n))
}

func handleLRange(args []resp.Value, w io.Writer, s *store.Store) {
	if len(args) != 3 {
		resp.WriteError(w, "ERR wrong number of arguments for 'lrange' command")
		return
	}

	start, err := strconv.Atoi(args[1].Str)
	if err != nil {
		resp.WriteError(w, "ERR value is not an integer or out of range")
		return
	}
	stop, err := strconv.Atoi(args[2].Str)
	if err != nil {
		resp.WriteError(w, "ERR value is not an integer or out of range")
		return
	}

	list, err := s.Range(args[0].Str, start, stop)
	if err != nil {
		resp.WriteError(w, err.Error())
		return
	}
	resp.WriteArray(w, list)
}

func handleCommand(v resp.Value, w io.Writer, s *store.Store) {
	if v.Typ != '*' || len(v.Array) == 0 {
		resp.WriteError(w, "ERR expected array of bulk strings")
		return
	}

	cmd := strings.ToUpper(v.Array[0].Str)
	args := v.Array[1:]

	if handler, ok := commandHandlers[cmd]; ok {
		handler(args, w, s)
	} else {
		resp.WriteError(w, fmt.Sprintf("ERR unknown command '%s'", v.Array[0].Str))
	}
}
