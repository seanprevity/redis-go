package aof

import (
	"bufio"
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
	writer *bufio.Writer
	mu     sync.Mutex
	path   string
	policy SyncPolicy

	stop      chan struct{}
	done      chan struct{}
	closeOnce sync.Once
	closeErr  error
}

func Open(path string, policy SyncPolicy) (*AOF, error) {
	file, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return nil, err
	}

	a := &AOF{
		file:   file,
		writer: bufio.NewWriter(file),
		path:   path,
		policy: policy,
	}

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

func (a *AOF) Append(cmd []string) error {
	a.mu.Lock()
	defer a.mu.Unlock()

	if err := resp.WriteArray(a.writer, cmd); err != nil {
		return err
	}

	if err := a.writer.Flush(); err != nil {
		return err
	}
	if a.policy == SyncAlways {
		return a.file.Sync()
	}
	return nil
}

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

		a.mu.Lock()
		defer a.mu.Unlock()

		flushErr := a.writer.Flush()
		syncErr := a.file.Sync()
		closeErr := a.file.Close()
		a.closeErr = errors.Join(flushErr, syncErr, closeErr)
	})
	return a.closeErr
}
