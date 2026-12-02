package main

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"syscall"

	"github.com/seanprevity/redis-go/resp"
	"github.com/seanprevity/redis-go/store"
)

func handleCommand(v resp.Value, conn net.Conn, s *store.Store) {
	if v.Typ != '*' || len(v.Array) == 0 {
		resp.WriteError(conn, "ERR expected array of bulk strings")
		return
	}

	cmd := strings.ToUpper(v.Array[0].Str)
	args := v.Array[1:]

	switch cmd {
	case "PING":
		switch len(args) {
		case 0:
			resp.WriteSimple(conn, "PONG")
		case 1:
			resp.WriteBulk(conn, args[0].Str)
		default:
			resp.WriteError(conn, "ERR wrong number of arguments for 'ping' command")
		}
	case "ECHO":
		if len(args) != 1 {
			resp.WriteError(conn, "ERR wrong number of arguments for 'echo' command")
			return
		}

		resp.WriteBulk(conn, args[0].Str)
	case "SET":
		if len(args) != 2 {
			resp.WriteError(conn, "ERR wrong number of arguments for 'set' command")
			return
		}

		s.Set(args[0].Str, args[1].Str)
		resp.WriteSimple(conn, "OK")
	case "GET":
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
	default:
		resp.WriteError(conn, fmt.Sprintf("ERR unknown command '%s'", v.Array[0].Str))
	}
}

func handleConnection(conn net.Conn, s *store.Store) {
	defer conn.Close()

	reader := bufio.NewReader(conn)

	for {
		v, err := resp.ReadValue(reader)
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, syscall.ECONNRESET) {
				fmt.Println("Client closed connection.")
				return
			}
			fmt.Printf("protocol error: %v\n", err)
			resp.WriteError(conn, "ERR Protocol error")
			return
		}
		handleCommand(v, conn, s)
	}
}

func main() {
	ln, err := net.Listen("tcp", ":6379")

	if err != nil {
		fmt.Println("error listening:", err)
		return
	}

	st := store.NewStore()

	for {
		conn, err := ln.Accept()

		if err != nil {
			fmt.Println("accept failed:", err)
			continue
		}

		go handleConnection(conn, st)
	}
}
