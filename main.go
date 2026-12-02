package main

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"

	"github.com/seanprevity/redis-go/resp"
)

func handleCommand(v resp.Value, conn net.Conn) {
	if v.Typ != '*' || len(v.Array) == 0 {
		conn.Write([]byte("-ERR expected array of bulk strings\r\n"))
		return
	}

	cmd := strings.ToUpper(v.Array[0].Str)
	args := v.Array[1:]

	switch cmd {
	case "PING":
		if len(args) == 0 {
			conn.Write([]byte("+PONG\r\n"))
			return
		}

		if len(args) != 1 {
			conn.Write([]byte("-ERR wrong number of arguments for 'ping' command\r\n"))
			return
		}

		fmt.Fprintf(conn, "$%d\r\n%s\r\n", len(args[0].Str), args[0].Str)
	case "ECHO":
		if len(args) != 1 {
			conn.Write([]byte("-ERR wrong number of arguments for 'echo' command\r\n"))
			return
		}

		fmt.Fprintf(conn, "$%d\r\n%s\r\n", len(args[0].Str), args[0].Str)
	default:
		fmt.Fprintf(conn, "-ERR unknown command '%s'\r\n", v.Array[0].Str)
	}
}

func handleConnection(conn net.Conn) {
	defer conn.Close()

	reader := bufio.NewReader(conn)

	for {
		v, err := resp.ReadValue(reader)
		if err != nil {
			if errors.Is(err, io.EOF) {
				fmt.Println("Client closed connection.")
				return
			}
			fmt.Printf("protocol error: %v\n", err)
			conn.Write([]byte("-ERR Protocol error\r\n"))
			return
		}
		handleCommand(v, conn)
	}
}

func main() {
	ln, err := net.Listen("tcp", ":6379")

	if err != nil {
		fmt.Println("error listening:", err)
		return
	}

	for {
		conn, err := ln.Accept()

		if err != nil {
			fmt.Println("accept failed:", err)
			continue
		}

		go handleConnection(conn)
	}
}
