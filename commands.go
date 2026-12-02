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

	val, ok := s.Get(args[0].Str)
	if !ok {
		resp.WriteNull(w)
		return
	}

	resp.WriteBulk(w, val)
}

func handleCommand(v resp.Value, w io.Writer, s *store.Store) {
	if v.Typ != '*' || len(v.Array) == 0 {
		resp.WriteError(w, "ERR expected array of bulk strings")
		return
	}

	cmd := strings.ToUpper(v.Array[0].Str)
	args := v.Array[1:]

	switch cmd {
	case "PING":
		handlePing(args, w, s)
	case "ECHO":
		handleEcho(args, w, s)
	case "SET":
		handleSet(args, w, s)
	case "GET":
		handleGet(args, w, s)
	default:
		resp.WriteError(w, fmt.Sprintf("ERR unknown command '%s'", v.Array[0].Str))
	}
}
