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

// Replays AOF file for persistence
func (a *AOF) Load(apply func(resp.Value)) error {
	file, err := os.Open(a.path)
	if err != nil {
		return err
	}
	defer file.Close()

	reader := bufio.NewReader(file)
	var good int64 // where last command ended - used for truncating crashed files

	for {
		v, err := resp.ReadValue(reader)
		if errors.Is(err, io.EOF) {
			return nil
		}
		if errors.Is(err, io.ErrUnexpectedEOF) {
			fmt.Fprintf(os.Stderr, "aof: last command is incomplete; truncating %s to %d bytes\n", a.path, good)
			return a.file.Truncate(good)
		}
		if err != nil {
			return fmt.Errorf("aof: corrupt at byte %d: %w", good, err)
		}

		apply(v)

		pos, err := file.Seek(0, io.SeekCurrent)
		if err != nil {
			return err
		}
		good = pos - int64(reader.Buffered())
	}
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
