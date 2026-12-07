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
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/seanprevity/redis-go/aof"
	"github.com/seanprevity/redis-go/resp"
	"github.com/seanprevity/redis-go/store"
)

// server owns the state shared by all connections.
type server struct {
	store *store.Store
	aof   *aof.AOF // nil means commands are not logged (tests without an AOF)
	// writeMu orders commands: reads hold RLock; a write holds Lock across its
	// handler and Append so AOF order matches store order; EXEC holds Lock for
	// its whole queue
	writeMu sync.RWMutex

	connMu  sync.Mutex            // guards conns and closing
	conns   map[net.Conn]struct{} // live client connections
	closing bool                  // set once shutdown starts to deny new connections
	wg      sync.WaitGroup        // one count per live connection goroutine

	rewrites sync.WaitGroup // running AOF rewrites

	// replications
	replid             string
	replMu             sync.Mutex
	replicas           map[*replica]struct{} // guarded by replMu
	masterOffset       atomic.Int64          // bytes of writes fed to replicas
	feedBuf            []byte                // feedReplicas' scratch space; guarded by writeMu
	replicaBufferLimit int
	link               atomic.Pointer[link] // nil when this server is a primary
	links              sync.WaitGroup       // running link goroutines
	linkRetry          time.Duration        // wait before reconnecting to the primary
}

func newServer(st *store.Store, log *aof.AOF) *server {
	return &server{
		store:              st,
		aof:                log,
		conns:              make(map[net.Conn]struct{}),
		replid:             newReplID(),
		replicas:           make(map[*replica]struct{}),
		replicaBufferLimit: defaultReplicaBufferLimit,
		linkRetry:          time.Second,
	}
}

// serve accepts clients until ln is closed.
func (srv *server) serve(ln net.Listener) {
	for {
		conn, err := ln.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return
			}
			fmt.Println("accept failed:", err)
			continue
		}

		// Register before starting the goroutine so wg.Add can't race with
		// shutdown's wg.Wait.
		srv.connMu.Lock()
		if srv.closing {
			srv.connMu.Unlock()
			conn.Close()
			continue
		}
		srv.conns[conn] = struct{}{}
		srv.wg.Add(1)
		srv.connMu.Unlock()

		go func() {
			defer srv.wg.Done()
			defer func() {
				srv.connMu.Lock()
				delete(srv.conns, conn)
				srv.connMu.Unlock()
			}()
			srv.handleConnection(conn)
		}()
	}
}

// shutdown stops accepting clients and drains the connected ones. Each
// connection gets a read deadline: an idle one wakes from
// ReadValue at once and exits, while one running a command finishes it,
// sends its replies, and exits on its next read. Connections still open
// after timeout are closed by force. It returns how many were forced.
func (srv *server) shutdown(ln net.Listener, timeout time.Duration) int {
	ln.Close()

	srv.connMu.Lock()
	srv.closing = true
	for conn := range srv.conns {
		conn.SetReadDeadline(time.Now())
	}
	srv.connMu.Unlock()

	drained := make(chan struct{})
	go func() {
		srv.wg.Wait()
		close(drained)
	}()

	select {
	case <-drained:
		return 0
	case <-time.After(timeout):
		// Force close
		srv.connMu.Lock()
		forced := len(srv.conns)
		for conn := range srv.conns {
			conn.Close()
		}
		srv.connMu.Unlock()
		<-drained
		return forced
	}
}

func (srv *server) handleConnection(conn net.Conn) {
	defer conn.Close()

	reader := bufio.NewReader(conn)
	writer := bufio.NewWriter(conn)
	cl := &client{}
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
			if errors.Is(err, os.ErrDeadlineExceeded) {
				// Shutdown: send replies for commands already run.
				flushReplies()
				return
			}
			if errors.Is(err, net.ErrClosed) {
				return // force-closed
			}
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, syscall.ECONNRESET) {
				fmt.Println("Client closed connection.")
				return
			}
			fmt.Printf("protocol error: %v\n", err)
			resp.WriteError(writer, "ERR Protocol error")
			flushReplies()
			return
		}

		if isPSYNC(v) && !cl.inMulti {
			if flushReplies() == nil {
				srv.serveReplica(conn, reader, writer)
			}
			return
		}

		if pos := srv.handleCommand(cl, v, writer); pos > end {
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
	maxmemory := flag.Int64("maxmemory", 0, "memory limit in bytes (estimated); 0 means unlimited")
	evictionFlag := flag.String("maxmemory-policy", "noeviction", "at the limit: noeviction or allkeys-lru")
	port := flag.Int("port", 6379, "TCP port to listen on")
	replicaOf := flag.String("replicaof", "", "start as a replica of host:port")
	flag.Parse()

	// A bad flag value exits with status 2
	policy, err := aof.ParsePolicy(*fsyncFlag)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	eviction, err := store.ParsePolicy(*evictionFlag)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	if *maxmemory < 0 {
		fmt.Fprintf(os.Stderr, "invalid maxmemory %d (want bytes >= 0)\n", *maxmemory)
		os.Exit(2)
	}
	var primaryHost, primaryPort string
	if *replicaOf != "" {
		primaryHost, primaryPort, err = net.SplitHostPort(*replicaOf)
		if p, perr := strconv.Atoi(primaryPort); err != nil || perr != nil || p < 0 || p > 65535 {
			fmt.Fprintf(os.Stderr, "invalid replicaof %q (want host:port)\n", *replicaOf)
			os.Exit(2)
		}
	}

	if *pprofFlag {
		runtime.SetMutexProfileFraction(1)
		go http.ListenAndServe("localhost:6060", nil)
	}

	st := store.NewStore()
	st.SetMaxMemory(*maxmemory, eviction)

	aofLog, err := aof.Open(*aofPath, policy)
	if err != nil {
		fmt.Println("open aof:", err)
		return
	}

	srv := newServer(st, aofLog)

	loadStart := time.Now()
	if err := srv.replay(aofLog); err != nil {
		fmt.Println("load aof:", err)
		aofLog.Close()
		return
	}
	fmt.Printf("loaded %s in %v (%d keys)\n", *aofPath, time.Since(loadStart).Round(time.Millisecond), st.DBSize())

	ln, err := net.Listen("tcp", fmt.Sprintf(":%d", *port))
	if err != nil {
		fmt.Println("error listening:", err)
		aofLog.Close()
		return
	}

	st.StartExpiry(100 * time.Millisecond)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	role := "primary"
	if primaryHost != "" {
		srv.writeMu.Lock()
		srv.startLink(primaryHost, primaryPort)
		srv.writeMu.Unlock()
		role = "replica of " + *replicaOf
	}
	fmt.Printf("listening on :%d as %s (appendfsync=%s, maxmemory=%d, maxmemory-policy=%s)\n", *port, role, *fsyncFlag, *maxmemory, eviction)
	go srv.serve(ln)
	<-ctx.Done()
	stop() // a second Ctrl-C kills the process at once

	fmt.Println("shutting down")
	srv.stopReplication() // no more writes from a primary
	if forced := srv.shutdown(ln, shutdownTimeout); forced > 0 {
		fmt.Printf("closed %d connection(s) that did not finish within %v\n", forced, shutdownTimeout)
	}
	// close AOF and store
	if err := aofLog.Close(); err != nil {
		fmt.Println("close aof:", err)
	}
	srv.rewrites.Wait() // a running rewrite gives up once the AOF is closed
	st.Close()
	fmt.Println("shutdown complete")
}

const shutdownTimeout = 5 * time.Second
