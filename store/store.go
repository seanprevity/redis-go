package store

import (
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

	// check again in case SET is called
	if cur, ok := s.expires[key]; ok && expired(cur, s.now()) {
		delete(s.data, key)
		delete(s.expires, key)
	}

	return "", false
}

func (s *Store) Remove(key string) {
	s.lock.Lock()
	defer s.lock.Unlock()
	delete(s.data, key)
	delete(s.expires, key)
}

func (s *Store) deleteExpired() {
	current := s.now()

	for {
		s.lock.Lock()
		deleted, i := 0, 0
		for key, exp := range s.expires {
			if expired(exp, current) {
				deleted++
				delete(s.data, key)
				delete(s.expires, key)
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
