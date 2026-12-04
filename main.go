package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/seanprevity/redis-go/aof"
	"github.com/seanprevity/redis-go/resp"
	"github.com/seanprevity/redis-go/store"
)

func handleConnection(conn net.Conn, s *store.Store, log *aof.AOF) {
	defer conn.Close()

	reader := bufio.NewReader(conn)
	writer := bufio.NewWriter(conn)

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

		handleCommand(v, writer, s, log)
		if err := writer.Flush(); err != nil {
			return
		}
	}
}

func main() {
	s := store.NewStore()

	aofLog, err := aof.Open("appendonly.aof")
	if err != nil {
		fmt.Println("open aof:", err)
		return
	}
	defer aofLog.Close()

	if err := aofLog.Load(func(v resp.Value) {
		handleCommand(v, io.Discard, s, nil)
	}); err != nil {
		fmt.Println("load aof:", err)
		return
	}

	s.StartExpiry(100 * time.Millisecond)
	defer s.Close()

	ln, err := net.Listen("tcp", ":6379")
	if err != nil {
		fmt.Println("error listening:", err)
		return
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		ln.Close()
	}()

	fmt.Println("listening on :6379")
	for {
		conn, err := ln.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				fmt.Println("shutting down")
				return
			}
			fmt.Println("accept failed:", err)
			continue
		}
		go handleConnection(conn, s, aofLog)
	}
}
