package main

import (
	"bufio"
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/seanprevity/redis-go/resp"
)

const readOnlyError = "READONLY You can't write against a read only replica."

// defaultReplicaBufferLimit is how much unsent stream a replica may fall behind
// by before the primary drops it (Redis's client-output-buffer-limit replica).
const defaultReplicaBufferLimit = 256 << 20

func newReplID() string {
	b := make([]byte, 20)
	rand.Read(b)
	return hex.EncodeToString(b)
}

// encodedLen is the size of entry as a RESP array of bulk strings.
func encodedLen(entry []string) int64 {
	n := len("*\r\n") + len(strconv.Itoa(len(entry)))
	for _, s := range entry {
		n += len("$\r\n\r\n") + len(strconv.Itoa(len(s))) + len(s)
	}
	return int64(n)
}

// ---- primary side ----

// replica is one connected replica, as seen by the primary. Writes are queued
// in buf and sent by the replica's own goroutine, so feeding never blocks.
type replica struct {
	addr string
	conn net.Conn
	mu   sync.Mutex
	cond *sync.Cond
	buf  []byte
	// spare is the buffer the writer last sent, reused as the next queue.
	spare []byte
	// dropped: over the buffer limit, stop now. closed: the link is ending,
	// send what's left and stop.
	dropped, closed bool
}

func newReplica(conn net.Conn) *replica {
	r := &replica{addr: conn.RemoteAddr().String(), conn: conn}
	r.cond = sync.NewCond(&r.mu)
	return r
}

// send queues b, or drops the replica if that would put it over limit.
func (r *replica) send(b []byte, limit int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.dropped || r.closed {
		return
	}
	if len(r.buf)+len(b) > limit {
		fmt.Printf("replica %s dropped: more than %d bytes behind\n", r.addr, limit)
		r.dropLocked()
		return
	}
	if len(r.buf) == 0 {
		r.cond.Signal() // the writer only waits on an empty queue
	}
	r.buf = append(r.buf, b...)
}

func (r *replica) drop() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.dropLocked()
}

// dropLocked frees the queue and closes the connection, which also unblocks
// a write stuck on a full socket. Caller holds r.mu.
func (r *replica) dropLocked() {
	r.dropped, r.buf = true, nil
	r.conn.Close()
	r.cond.Signal()
}

func (r *replica) close() {
	r.mu.Lock()
	r.closed = true
	r.mu.Unlock()
	r.cond.Signal()
}

// next waits for queued bytes. ok is false once there is nothing more to send.
func (r *replica) next() (b []byte, ok bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for len(r.buf) == 0 && !r.dropped && !r.closed {
		r.cond.Wait()
	}
	if r.dropped {
		return nil, false
	}
	b, r.buf, r.spare = r.buf, r.spare[:0], nil
	return b, len(b) > 0
}

// recycle hands back a sent buffer for reuse, unless it's grown huge.
func (r *replica) recycle(b []byte) {
	if cap(b) > 4<<20 {
		return
	}
	r.mu.Lock()
	r.spare = b
	r.mu.Unlock()
}

// batchPause and batchSize: after sending less than batchSize, the writer
// waits batchPause so busy streams go out in big writes, not one per command.
const (
	batchPause = time.Millisecond
	batchSize  = 16 << 10
)

// stream sends queued writes until the replica is dropped or closed.
func (r *replica) stream() {
	for {
		b, ok := r.next()
		if !ok {
			return
		}
		if _, err := r.conn.Write(b); err != nil {
			return
		}
		r.recycle(b)
		if len(b) < batchSize {
			time.Sleep(batchPause)
		}
	}
}

// feedReplicas sends entry to every replica. Caller holds writeMu.Lock, so
// replicas get entries in AOF order. Never blocks.
func (srv *server) feedReplicas(entry []string) {
	srv.masterOffset.Add(encodedLen(entry))
	srv.replMu.Lock()
	defer srv.replMu.Unlock()
	if len(srv.replicas) == 0 {
		return
	}
	srv.feedBuf = resp.AppendArray(srv.feedBuf[:0], entry)
	for r := range srv.replicas {
		r.send(srv.feedBuf, srv.replicaBufferLimit)
	}
}

// isPSYNC reports whether v is a PSYNC command.
func isPSYNC(v resp.Value) bool {
	return v.Typ == '*' && len(v.Array) > 0 && strings.EqualFold(v.Array[0].Str, "PSYNC")
}

// serveReplica turns conn into a replication link: a full sync, then every
// write until the replica disconnects or the server shuts down.
func (srv *server) serveReplica(conn net.Conn, r *bufio.Reader, w *bufio.Writer) {
	// Snapshot and register under one lock, so every write is either in the
	// snapshot or in the stream, never both or neither.
	srv.writeMu.RLock()
	snap := srv.store.Snapshot()
	rep := newReplica(conn)
	srv.replMu.Lock()
	srv.replicas[rep] = struct{}{}
	srv.replMu.Unlock()
	offset := srv.masterOffset.Load()
	srv.writeMu.RUnlock()

	defer func() {
		srv.replMu.Lock()
		delete(srv.replicas, rep)
		srv.replMu.Unlock()
		fmt.Printf("replica %s disconnected\n", rep.addr)
	}()

	var payload bytes.Buffer
	emitSnapshot(snap, func(e []string) error { return resp.WriteArray(&payload, e) })
	fmt.Fprintf(w, "+FULLRESYNC %s %d\r\n$%d\r\n", srv.replid, offset, payload.Len())
	w.Write(payload.Bytes())
	w.WriteString("\r\n")
	if err := w.Flush(); err != nil {
		rep.close()
		return
	}
	fmt.Printf("replica %s connected: full sync of %d keys (%d bytes)\n", rep.addr, len(snap), payload.Len())

	done := make(chan struct{})
	go func() {
		defer close(done)
		rep.stream()
	}()
	// Replicas send nothing; reading only notices disconnects and shutdown's deadline.
	io.Copy(io.Discard, r)
	rep.close()
	<-done
}

// ---- replica side ----

// link is this server's connection to its primary.
type link struct {
	host, port string
	stop       chan struct{}
	stopped    atomic.Bool // set under writeMu.Lock; execute drops commands after it
	up         atomic.Bool
	offset     atomic.Int64 // primary's offset of the last applied byte
	syncs      atomic.Int64 // full syncs completed

	mu   sync.Mutex
	conn net.Conn
}

func (l *link) addr() string { return net.JoinHostPort(l.host, l.port) }

// setConn records the live connection, or reports false if the link stopped.
func (l *link) setConn(c net.Conn) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.stopped.Load() {
		return false
	}
	l.conn = c
	return true
}

// startLink makes this server a replica of host:port. Caller holds writeMu.Lock.
func (srv *server) startLink(host, port string) {
	srv.stopLink()
	l := &link{host: host, port: port, stop: make(chan struct{})}
	srv.link.Store(l)
	srv.links.Go(func() { srv.runLink(l) })
}

// stopLink makes this server a primary again, keeping its data. Caller holds
// writeMu.Lock.
func (srv *server) stopLink() {
	l := srv.link.Swap(nil)
	if l == nil {
		return
	}
	l.mu.Lock()
	l.stopped.Store(true)
	if l.conn != nil {
		l.conn.Close()
	}
	l.mu.Unlock()
	close(l.stop)
}

// stopReplication stops the link to the primary and waits for it to exit.
func (srv *server) stopReplication() {
	srv.writeMu.Lock()
	srv.stopLink()
	srv.writeMu.Unlock()
	srv.links.Wait()
}

// runLink syncs from the primary, reconnecting after any failure until stopped.
func (srv *server) runLink(l *link) {
	for {
		err := srv.syncFrom(l)
		l.up.Store(false)
		if l.stopped.Load() {
			return
		}
		fmt.Printf("link to primary %s down: %v\n", l.addr(), err)
		select {
		case <-l.stop:
			return
		case <-time.After(srv.linkRetry):
		}
	}
}

var errStopped = errors.New("link stopped")

// syncFrom does one full sync from the primary, then applies its stream
// until the connection fails.
func (srv *server) syncFrom(l *link) error {
	conn, err := net.DialTimeout("tcp", l.addr(), time.Second)
	if err != nil {
		return err
	}
	defer conn.Close()
	if !l.setConn(conn) {
		return errStopped
	}
	r := bufio.NewReader(conn)

	start := time.Now()
	if err := resp.WriteArray(conn, []string{"PSYNC", "?", "-1"}); err != nil {
		return err
	}
	v, err := resp.ReadValue(r)
	if err != nil {
		return err
	}
	fields := strings.Fields(v.Str)
	if v.Typ != '+' || len(fields) != 3 || fields[0] != "FULLRESYNC" {
		return fmt.Errorf("unexpected PSYNC reply %q", v.Str)
	}
	offset, err := strconv.ParseInt(fields[2], 10, 64)
	if err != nil {
		return fmt.Errorf("bad offset in %q", v.Str)
	}
	payload, err := resp.ReadValue(r)
	if err != nil {
		return err
	}
	if payload.Typ != '$' {
		return fmt.Errorf("expected snapshot bulk string, got %q", payload.Typ)
	}

	// Load the snapshot as one transaction: clients never see it half loaded,
	// and in our own AOF a sync cut off by a crash is dropped on load.
	cl := &client{link: l}
	apply := func(v resp.Value) { srv.execute(cl, v, io.Discard, true) }
	apply(command1("MULTI"))
	apply(command1("FLUSHALL"))
	pr := bufio.NewReader(strings.NewReader(payload.Str))
	keys := 0
	for {
		v, err := resp.ReadValue(pr)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Errorf("snapshot: %w", err)
		}
		apply(v)
		keys++
	}
	apply(command1("EXEC"))
	if l.stopped.Load() {
		return errStopped
	}
	l.offset.Store(offset)
	l.up.Store(true)
	l.syncs.Add(1)
	fmt.Printf("full sync from %s: %d commands in %v\n", l.addr(), keys, time.Since(start).Round(time.Millisecond))

	for {
		v, err := resp.ReadValue(r)
		if err != nil {
			return err
		}
		apply(v)
		l.offset.Add(encodedLen(stringArgs(v.Array)))
	}
}

// command1 is a one-word command value, like MULTI.
func command1(name string) resp.Value {
	return resp.Value{Typ: '*', Array: []resp.Value{{Typ: '$', Str: name}}}
}

// replicaOf runs REPLICAOF host port, or REPLICAOF NO ONE. Caller holds writeMu.Lock.
func (srv *server) replicaOf(args []resp.Value, w io.Writer) {
	host, port := args[0].Str, args[1].Str
	if strings.EqualFold(host, "no") && strings.EqualFold(port, "one") {
		if srv.link.Load() != nil {
			srv.stopLink()
			fmt.Println("replication stopped; now a primary")
		}
		resp.WriteSimple(w, "OK")
		return
	}
	if p, err := strconv.Atoi(port); err != nil || p < 0 || p > 65535 {
		resp.WriteError(w, "ERR Invalid master port")
		return
	}
	if l := srv.link.Load(); l != nil && l.host == host && l.port == port {
		resp.WriteSimple(w, "OK Already connected to specified master")
		return
	}
	srv.startLink(host, port)
	resp.WriteSimple(w, "OK")
}

// replicationInfo is the INFO replication section.
func (srv *server) replicationInfo() string {
	srv.replMu.Lock()
	n := len(srv.replicas)
	srv.replMu.Unlock()

	var b strings.Builder
	b.WriteString("# Replication\r\n")
	if l := srv.link.Load(); l != nil {
		status := "down"
		if l.up.Load() {
			status = "up"
		}
		fmt.Fprintf(&b, "role:slave\r\nmaster_host:%s\r\nmaster_port:%s\r\nmaster_link_status:%s\r\nslave_repl_offset:%d\r\n",
			l.host, l.port, status, l.offset.Load())
	} else {
		b.WriteString("role:master\r\n")
	}
	fmt.Fprintf(&b, "connected_slaves:%d\r\nmaster_replid:%s\r\nmaster_repl_offset:%d\r\n", n, srv.replid, srv.masterOffset.Load())
	return b.String()
}
