package store

import "sync"

type Store struct {
	data map[string]string
	lock sync.RWMutex
}

func (s *Store) Set(key, value string) {
	s.lock.Lock()
	defer s.lock.Unlock()

	s.data[key] = value
}

func (s *Store) Get(key string) (string, bool) {
	s.lock.RLock()
	defer s.lock.RUnlock()

	val, ok := s.data[key]
	return val, ok
}

func NewStore() *Store {
	return &Store{
		data: make(map[string]string),
	}
}
