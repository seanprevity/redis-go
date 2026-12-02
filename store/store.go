package store

import (
	"sync"
	"time"
)

type Store struct {
	data map[string]Item
	lock sync.RWMutex
	now  func() time.Time
}

type Item struct {
	value      string
	expireTime time.Time
}

func (s *Store) Set(key, value string, ttl time.Duration) {
	s.lock.Lock()
	defer s.lock.Unlock()

	item := Item{value: value}
	if ttl > 0 {
		item.expireTime = s.now().Add(ttl)
	}

	s.data[key] = item
}

func (s *Store) Get(key string) (string, bool) {
	s.lock.RLock()
	item, ok := s.data[key]
	s.lock.RUnlock()

	if !ok {
		return "", false
	}

	if !item.expired(s.now()) {
		return item.value, ok
	}

	s.lock.Lock()
	defer s.lock.Unlock()

	// check again in case SET is called
	if cur, ok := s.data[key]; ok && cur.expired(s.now()) {
		delete(s.data, key)
	}

	return "", false
}

func (s *Store) Remove(key string) {
	s.lock.Lock()
	defer s.lock.Unlock()
	delete(s.data, key)
}

func (it Item) expired(now time.Time) bool {
	return !it.expireTime.IsZero() && now.After(it.expireTime)
}

func NewStore() *Store {
	return &Store{
		data: make(map[string]Item),
		now:  time.Now,
	}
}

// used for tests to manually adjust the time
func NewStoreWithClock(now func() time.Time) *Store {
	s := NewStore()
	s.now = now
	return s
}
