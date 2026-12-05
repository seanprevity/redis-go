package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	_ "net/http/pprof"
	"os"
	"os/signal"
	"runtime"
	"sync"
	"syscall"
	"time"

	"github.com/seanprevity/redis-go/aof"
	"github.com/seanprevity/redis-go/resp"
	"github.com/seanprevity/redis-go/store"
)

// server owns the state shared by all connections.
type server struct {
	store   *store.Store
	aof     *aof.AOF   // nil means commands are not logged (tests without an AOF)
	writeMu sync.Mutex // held across a write handler and its Append so AOF order matches store order
}

func newServer(st *store.Store, log *aof.AOF) *server {
	return &server{store: st, aof: log}
}

func (srv *server) handleConnection(conn net.Conn) {
	defer conn.Close()

	reader := bufio.NewReader(conn)
	writer := bufio.NewWriter(conn)
	var end, durable int64

	// flushReplies makes this batch's writes durable, then sends the replies.
	flushReplies := func() error {
		if end > durable {
			if err := srv.aof.WaitDurable(end); err != nil {
				fmt.Printf("aof write failed: %v\n", err)
			}
			durable = end
		}
		return writer.Flush()
	}

	for {
		v, err := resp.ReadValue(reader)
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, syscall.ECONNRESET) {
				fmt.Println("Client closed connection.")
				return
			}
			fmt.Printf("protocol error: %v\n", err)
			resp.WriteError(writer, "ERR Protocol error")
			flushReplies()
			return
		}

		if pos := srv.handleCommand(v, writer); pos > end {
			end = pos
		}

		if reader.Buffered() == 0 {
			if err := flushReplies(); err != nil {
				return
			}
		}
	}
}

func main() {
	fsyncFlag := flag.String("appendfsync", "everysec", "AOF fsync policy: always, everysec, or no")
	aofPath := flag.String("aof", "appendonly.aof", "path to the append-only file")
	pprofFlag := flag.Bool("pprof", false, "serve profiling data on localhost:6060")
	flag.Parse()

	// A bad flag value exits with status 2
	policy, err := aof.ParsePolicy(*fsyncFlag)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}

	if *pprofFlag {
		runtime.SetMutexProfileFraction(1)
		go http.ListenAndServe("localhost:6060", nil)
	}

	st := store.NewStore()

	aofLog, err := aof.Open(*aofPath, policy)
	if err != nil {
		fmt.Println("open aof:", err)
		return
	}
	defer aofLog.Close()

	srv := newServer(st, aofLog)

	if err := aofLog.Load(srv.replayCommand); err != nil {
		fmt.Println("load aof:", err)
		return
	}

	st.StartExpiry(100 * time.Millisecond)
	defer st.Close()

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

	fmt.Printf("listening on :6379 (appendfsync=%s)\n", *fsyncFlag)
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
		go srv.handleConnection(conn)
	}
}
