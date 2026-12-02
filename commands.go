package main

import (
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/seanprevity/redis-go/resp"
	"github.com/seanprevity/redis-go/store"
)

func handlePing(args []resp.Value, conn net.Conn, _ *store.Store) {
	switch len(args) {
	case 0:
		resp.WriteSimple(conn, "PONG")
	case 1:
		resp.WriteBulk(conn, args[0].Str)
	default:
		resp.WriteError(conn, "ERR wrong number of arguments for 'ping' command")
	}
}

func handleEcho(args []resp.Value, conn net.Conn, _ *store.Store) {
	if len(args) != 1 {
		resp.WriteError(conn, "ERR wrong number of arguments for 'echo' command")
		return
	}
	resp.WriteBulk(conn, args[0].Str)
}

func handleSet(args []resp.Value, conn net.Conn, s *store.Store) {
	if len(args) < 2 {
		resp.WriteError(conn, "ERR wrong number of arguments for 'set' command")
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
				resp.WriteError(conn, "ERR syntax error")
				return
			}

			n, err := strconv.Atoi(args[i+1].Str)
			if err != nil {
				resp.WriteError(conn, "ERR value is not an integer or out of range")
				return
			}

			if n <= 0 {
				resp.WriteError(conn, "ERR invalid expire time in 'set' command")
				return
			}

			unit := time.Second
			if opt == "PX" {
				unit = time.Millisecond
			}

			ttl = time.Duration(n) * unit
			i++
		default:
			resp.WriteError(conn, "ERR syntax error")
			return
		}
	}

	s.Set(key, value, ttl)
	resp.WriteSimple(conn, "OK")
}

func handleGet(args []resp.Value, conn net.Conn, s *store.Store) {
	if len(args) != 1 {
		resp.WriteError(conn, "ERR wrong number of arguments for 'get' command")
		return
	}

	val, ok := s.Get(args[0].Str)
	if !ok {
		resp.WriteNull(conn)
		return
	}

	resp.WriteBulk(conn, val)
}

func handleCommand(v resp.Value, conn net.Conn, s *store.Store) {
	if v.Typ != '*' || len(v.Array) == 0 {
		resp.WriteError(conn, "ERR expected array of bulk strings")
		return
	}

	cmd := strings.ToUpper(v.Array[0].Str)
	args := v.Array[1:]

	switch cmd {
	case "PING":
		handlePing(args, conn, s)
	case "ECHO":
		handleEcho(args, conn, s)
	case "SET":
		handleSet(args, conn, s)
	case "GET":
		handleGet(args, conn, s)
	default:
		resp.WriteError(conn, fmt.Sprintf("ERR unknown command '%s'", v.Array[0].Str))
	}
}
