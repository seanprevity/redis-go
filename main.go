package main

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net"
	"syscall"
	"time"

	"github.com/seanprevity/redis-go/resp"
	"github.com/seanprevity/redis-go/store"
)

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

	s := store.NewStore()
	s.StartExpiry(100 * time.Millisecond)
	defer s.Close()

	for {
		conn, err := ln.Accept()

		if err != nil {
			fmt.Println("accept failed:", err)
			continue
		}
		go handleConnection(conn, s)
	}
}
