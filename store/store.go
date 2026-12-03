package store

import (
	"errors"
	"math"
	"strconv"
	"sync"
	"time"
)

type Store struct {
	data      map[string]string
	expires   map[string]time.Time
	lock      sync.RWMutex
	now       func() time.Time
	stop      chan struct{}
	closeOnce sync.Once
}

var (
	ErrNotInteger = errors.New("value is not an integer or out of range")
	ErrOverflow   = errors.New("increment or decrement would overflow")
)

func (s *Store) Set(key, value string, ttl time.Duration) {
	s.lock.Lock()
	defer s.lock.Unlock()

	if ttl > 0 {
		s.expires[key] = s.now().Add(ttl)
	} else {
		delete(s.expires, key)
	}

	s.data[key] = value
}

func (s *Store) Get(key string) (string, bool) {
	s.lock.RLock()
	value, ok := s.data[key]
	expireTime := s.expires[key]
	s.lock.RUnlock()

	if !ok {
		return "", false
	}

	if !expired(expireTime, s.now()) {
		return value, ok
	}

	s.lock.Lock()
	defer s.lock.Unlock()

	s.expireIfNeeded(key)

	return "", false
}

func (s *Store) TTL(key string) (remaining time.Duration, hasTTL, exists bool) {
	s.lock.Lock()
	defer s.lock.Unlock()

	s.expireIfNeeded(key)

	if _, ok := s.data[key]; !ok {
		return 0, false, false
	}

	exp, ok := s.expires[key]
	if !ok {
		return 0, false, true
	}

	return exp.Sub(s.now()), true, true
}

func (s *Store) IncrBy(key string, delta int64) (int64, error) {
	s.lock.Lock()
	defer s.lock.Unlock()

	s.expireIfNeeded(key)

	var n int64
	if val, ok := s.data[key]; ok {
		parsed, err := strconv.ParseInt(val, 10, 64)
		if err != nil {
			return 0, ErrNotInteger
		}
		n = parsed
	}

	if (delta > 0 && n > math.MaxInt64-delta) || (delta < 0 && n < math.MinInt64-delta) {
		return 0, ErrOverflow
	}

	n += delta
	s.data[key] = strconv.FormatInt(n, 10)
	return n, nil
}

func (s *Store) Remove(key string) bool {
	s.lock.Lock()
	defer s.lock.Unlock()

	s.expireIfNeeded(key)

	if _, ok := s.data[key]; ok {
		delete(s.data, key)
		delete(s.expires, key)
		return true
	}

	return false
}

func (s *Store) deleteExpired() {
	for {
		s.lock.Lock()
		deleted, i := 0, 0
		for key := range s.expires {
			if s.expireIfNeeded(key) {
				deleted++
			}
			i++
			if i == 20 {
				break
			}
		}
		s.lock.Unlock()
		if deleted < 5 {
			break
		}
	}

}

func (s *Store) StartExpiry(interval time.Duration) {
	stop := make(chan struct{})
	s.stop = stop

	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		for {
			select {
			case <-ticker.C:
				s.deleteExpired()
			case <-stop:
				return
			}
		}
	}()
}

func (s *Store) Close() {
	s.closeOnce.Do(func() {
		if s.stop != nil {
			close(s.stop)
		}
	})
}

func expired(expireTime, now time.Time) bool {
	return !expireTime.IsZero() && now.After(expireTime)
}

func (s *Store) expireIfNeeded(key string) bool {
	if exp, ok := s.expires[key]; ok && expired(exp, s.now()) {
		delete(s.data, key)
		delete(s.expires, key)
		return true
	}
	return false
}

func NewStore() *Store {
	return &Store{
		data:    make(map[string]string),
		expires: make(map[string]time.Time),
		now:     time.Now,
	}
}

// used for tests to manually adjust the time
func NewStoreWithClock(now func() time.Time) *Store {
	s := NewStore()
	s.now = now
	return s
}
