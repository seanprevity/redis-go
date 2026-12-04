package aof

import (
	"bufio"
	"errors"
	"io"
	"os"
	"sync"

	"github.com/seanprevity/redis-go/resp"
)

type AOF struct {
	file   *os.File
	writer *bufio.Writer
	mu     sync.Mutex
	path   string
}

func Open(path string) (*AOF, error) {
	file, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return nil, err
	}

	return &AOF{
		file:   file,
		writer: bufio.NewWriter(file),
		path:   path,
	}, nil
}

func (a *AOF) Append(cmd []string) error {
	a.mu.Lock()
	defer a.mu.Unlock()

	if err := resp.WriteArray(a.writer, cmd); err != nil {
		return err
	}
	return a.writer.Flush()
}

func (a *AOF) Load(apply func(resp.Value)) error {
	file, err := os.Open(a.path)
	if err != nil {
		return err
	}
	defer file.Close()

	reader := bufio.NewReader(file)
	for {
		v, err := resp.ReadValue(reader)
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		apply(v)
	}
}

func (a *AOF) Close() error {
	a.mu.Lock()
	defer a.mu.Unlock()

	flushErr := a.writer.Flush()
	closeErr := a.file.Close()
	return errors.Join(flushErr, closeErr)
}
