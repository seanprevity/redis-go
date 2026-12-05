package aof

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/seanprevity/redis-go/resp"
)

type SyncPolicy int

const (
	SyncAlways SyncPolicy = iota
	SyncEverySec
	SyncNo
)

// turns "always", "everysec", or "no" into a SyncPolicy.
func ParsePolicy(s string) (SyncPolicy, error) {
	switch strings.ToLower(s) {
	case "always":
		return SyncAlways, nil
	case "everysec":
		return SyncEverySec, nil
	case "no":
		return SyncNo, nil
	}
	return 0, fmt.Errorf("unknown appendfsync policy %q (want always, everysec, or no)", s)
}

const syncInterval = time.Second

type AOF struct {
	file   *os.File
	path   string
	policy SyncPolicy

	mu       sync.Mutex    // guards pending and appended
	pending  *bytes.Buffer // entries in memory, not in the file yet
	appended int64         // total bytes ever appended (end of latest entry)

	flushMu sync.Mutex // ensures only one goroutine writes to the file at a time
	flushed int64      // bytes written to the file so far

	stop      chan struct{}
	done      chan struct{}
	closeOnce sync.Once
	closeErr  error
	syncFn    func() error // fsync for SyncAlways; tests replace it
}

// Opens the file and initializes the AOF and its policy
func Open(path string, policy SyncPolicy) (*AOF, error) {
	file, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return nil, err
	}

	a := &AOF{
		file:    file,
		path:    path,
		policy:  policy,
		pending: new(bytes.Buffer),
	}

	a.syncFn = a.file.Sync

	if policy == SyncEverySec {
		a.stop = make(chan struct{})
		a.done = make(chan struct{})
		go a.syncLoop(syncInterval)
	}
	return a, nil
}

// syncLoop fsyncs the file on every tick until stop is closed.
// It doesn't take a.mu: it never touches the buffered writer, and
// os.File is safe to use from multiple goroutines.
func (a *AOF) syncLoop(interval time.Duration) {
	defer close(a.done)

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			if err := a.file.Sync(); err != nil {
				fmt.Fprintf(os.Stderr, "aof fsync failed: %v\n", err)
			}
		case <-a.stop:
			return
		}
	}
}

// WaitDurable returns once every byte up to pos is in the file (and synced,
// with SyncAlways).
func (a *AOF) WaitDurable(pos int64) error {
	a.flushMu.Lock()
	defer a.flushMu.Unlock()

	if a.flushed >= pos {
		return nil
	}
	return a.flushLocked()
}

// flushLocked writes everything pending to the file.
func (a *AOF) flushLocked() error {
	a.mu.Lock()
	batch := a.pending
	a.pending = new(bytes.Buffer)
	end := a.appended
	a.mu.Unlock()

	if batch.Len() > 0 {
		if _, err := a.file.Write(batch.Bytes()); err != nil {
			return err
		}
		if a.policy == SyncAlways {
			if err := a.syncFn(); err != nil {
				return err
			}
		}
	}

	a.flushed = end
	return nil
}

// Append adds cmd to the in-memory buffer and returns its end position.
func (a *AOF) Append(cmd []string) (int64, error) {
	a.mu.Lock()
	defer a.mu.Unlock()

	before := a.pending.Len()
	if err := resp.WriteArray(a.pending, cmd); err != nil {
		return 0, err
	}

	a.appended += int64(a.pending.Len() - before)
	return a.appended, nil
}

// Load replays the AOF, calling apply for each command in order.
//
// A transaction is logged as MULTI, its commands, then EXEC. Load holds a
// transaction back until its EXEC has been read and then applies it whole
// (MULTI and EXEC included), so a transaction cut off by a crash is dropped,
// and the file is truncated.
func (a *AOF) Load(apply func(resp.Value)) error {
	file, err := os.Open(a.path)
	if err != nil {
		return err
	}
	defer file.Close()

	reader := bufio.NewReader(file)
	var good int64          // where the last complete command ended
	var txn []resp.Value    // an open transaction, from its MULTI on
	var txnStart int64 = -1 // where the open transaction's MULTI begins, or -1

	for {
		v, err := resp.ReadValue(reader)
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			cut := good
			if txnStart >= 0 {
				cut = txnStart
				fmt.Fprintf(os.Stderr, "aof: last transaction has no EXEC; dropping it and truncating %s to %d bytes\n", a.path, cut)
			} else if errors.Is(err, io.ErrUnexpectedEOF) {
				fmt.Fprintf(os.Stderr, "aof: last command is incomplete; truncating %s to %d bytes\n", a.path, cut)
			} else {
				return nil // clean end of file
			}
			return a.file.Truncate(cut)
		}
		if err != nil {
			return fmt.Errorf("aof: corrupt at byte %d: %w", good, err)
		}

		switch {
		case isWord(v, "MULTI"):
			txnStart, txn = good, []resp.Value{v}
		case txnStart >= 0:
			txn = append(txn, v)
			if isWord(v, "EXEC") {
				for _, t := range txn {
					apply(t)
				}
				txnStart, txn = -1, nil
			}
		default:
			apply(v)
		}

		pos, err := file.Seek(0, io.SeekCurrent)
		if err != nil {
			return err
		}
		good = pos - int64(reader.Buffered())
	}
}

// isWord reports whether v is the one-word command word (like MULTI).
func isWord(v resp.Value, word string) bool {
	return v.Typ == '*' && len(v.Array) == 1 && strings.EqualFold(v.Array[0].Str, word)
}

// Close stops background syncing, writes out anything buffered, syncs once
// more, and closes the file.
func (a *AOF) Close() error {
	a.closeOnce.Do(func() {
		if a.stop != nil {
			close(a.stop)
			<-a.done
		}

		a.flushMu.Lock()
		defer a.flushMu.Unlock()

		flushErr := a.flushLocked()
		syncErr := a.file.Sync()
		closeErr := a.file.Close()
		a.closeErr = errors.Join(flushErr, syncErr, closeErr)
	})
	return a.closeErr
}
