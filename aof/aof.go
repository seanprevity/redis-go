package aof

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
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
	file   atomic.Pointer[os.File] // swapped by Rewrite; syncLoop reads it without a lock
	path   string
	policy SyncPolicy

	mu         sync.Mutex    // guards pending, appended and rewriteBuf
	pending    *bytes.Buffer // entries in memory, not in the file yet
	appended   int64         // total bytes ever appended (end of latest entry)
	rewriteBuf *bytes.Buffer // non-nil during a rewrite: a copy of every Append since it began

	flushMu sync.Mutex // ensures only one goroutine writes to the file at a time
	flushed int64      // bytes written to the file so far

	stop      chan struct{}
	done      chan struct{}
	closeOnce sync.Once
	closeErr  error
	syncFn    func() error // fsync for SyncAlways; tests replace it

	closed       atomic.Bool  // set by Close; a running rewrite gives up
	beforeRename func() error // test hook: runs before Rewrite's final step
}

var (
	ErrRewriteInProgress = errors.New("ERR Background append only file rewriting already in progress")
	errClosed            = errors.New("aof closed during rewrite")
)

// tempPath is where Rewrite builds the new file.
func tempPath(path string) string {
	return path + ".rewrite.tmp"
}

// Opens the file and initializes the AOF and its policy
func Open(path string, policy SyncPolicy) (*AOF, error) {
	if err := os.Remove(tempPath(path)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}

	file, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return nil, err
	}

	a := &AOF{
		path:    path,
		policy:  policy,
		pending: new(bytes.Buffer),
	}
	a.file.Store(file)
	a.syncFn = func() error { return a.file.Load().Sync() }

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
			// The file may have just been swapped out and closed by Rewrite.
			if err := a.file.Load().Sync(); err != nil && !errors.Is(err, os.ErrClosed) {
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
		if _, err := a.file.Load().Write(batch.Bytes()); err != nil {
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
	if a.rewriteBuf != nil {
		a.rewriteBuf.Write(a.pending.Bytes()[before:])
	}

	a.appended += int64(a.pending.Len() - before)
	return a.appended, nil
}

// BeginRewrite starts copying every Append into the rewrite buffer.
func (a *AOF) BeginRewrite() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.rewriteBuf != nil {
		return ErrRewriteInProgress
	}
	a.rewriteBuf = new(bytes.Buffer)
	return nil
}

// catchUpLimit: Rewrite drains the buffer without locks until a pass is
// smaller than this, so little is left for the locked final step.
const catchUpLimit = 64 * 1024

// Rewrite writes snapshot's entries plus everything appended since
// BeginRewrite to a temp file, then renames it over the AOF. On error the old
// file is untouched and the temp file is removed.
func (a *AOF) Rewrite(snapshot func(emit func([]string) error) error) error {
	tmp := tempPath(a.path)
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_RDWR|os.O_APPEND, 0644)
	if err != nil {
		a.endRewrite()
		return err
	}
	swapped := false
	defer func() {
		if !swapped {
			f.Close()
			os.Remove(tmp)
			a.endRewrite()
		}
	}()

	w := bufio.NewWriterSize(f, 64*1024)
	err = snapshot(func(cmd []string) error {
		if a.closed.Load() {
			return errClosed
		}
		return resp.WriteArray(w, cmd)
	})
	if err != nil {
		return err
	}
	if err := w.Flush(); err != nil {
		return err
	}

	// Add newly written commands to new file
	for {
		a.mu.Lock()
		chunk := a.rewriteBuf
		a.rewriteBuf = new(bytes.Buffer)
		a.mu.Unlock()
		if _, err := f.Write(chunk.Bytes()); err != nil {
			return err
		}
		if chunk.Len() < catchUpLimit {
			break
		}
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if a.beforeRename != nil {
		if err := a.beforeRename(); err != nil {
			return err
		}
	}

	// Final step: no batch may reach the old file and no Append may happen
	// until the new file is in place.
	a.flushMu.Lock()
	defer a.flushMu.Unlock()
	a.mu.Lock()
	defer a.mu.Unlock()

	if a.closed.Load() {
		return errClosed
	}
	if _, err := f.Write(a.rewriteBuf.Bytes()); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if err := os.Rename(tmp, a.path); err != nil {
		return err
	}
	swapped = true
	if err := syncDir(a.path); err != nil {
		fmt.Fprintf(os.Stderr, "aof: fsync directory after rewrite: %v\n", err)
	}

	a.file.Swap(f).Close()
	a.pending = new(bytes.Buffer)
	a.flushed = a.appended
	a.rewriteBuf = nil
	return nil
}

// endRewrite stops buffering after a failed rewrite.
func (a *AOF) endRewrite() {
	a.mu.Lock()
	a.rewriteBuf = nil
	a.mu.Unlock()
}

// syncDir fsyncs the directory holding path, so a rename survives a crash.
func syncDir(path string) error {
	d, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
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
			return a.file.Load().Truncate(cut)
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
		a.closed.Store(true)
		if a.stop != nil {
			close(a.stop)
			<-a.done
		}

		a.flushMu.Lock()
		defer a.flushMu.Unlock()

		f := a.file.Load()
		flushErr := a.flushLocked()
		syncErr := f.Sync()
		closeErr := f.Close()
		a.closeErr = errors.Join(flushErr, syncErr, closeErr)
	})
	return a.closeErr
}
