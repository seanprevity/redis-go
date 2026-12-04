package store

import (
	"errors"
	"math"
	"strconv"
	"sync"
	"time"
)

type Store struct {
	data      map[string]any
	expires   map[string]time.Time
	lock      sync.RWMutex
	now       func() time.Time
	stop      chan struct{}
	closeOnce sync.Once
}

type list struct {
	buf  []string
	head int
	n    int
}

type Expiry struct {
	TTL time.Duration // time from now that it expires
	At  time.Time     // unix timestamp when it expires
}

var (
	ErrNotInteger = errors.New("ERR value is not an integer or out of range")
	ErrOverflow   = errors.New("ERR increment or decrement would overflow")
	ErrWrongType  = errors.New("WRONGTYPE Operation against a key holding the wrong kind of value")
)

func (s *Store) Set(key, value string, exp Expiry) time.Time {
	s.lock.Lock()
	defer s.lock.Unlock()

	expireAt := exp.At
	if exp.TTL > 0 {
		expireAt = s.now().Add(exp.TTL)
	}

	if expireAt.IsZero() {
		delete(s.expires, key)
	} else {
		s.expires[key] = expireAt
	}
	s.data[key] = value
	return expireAt
}

func (s *Store) Push(key string, values []string, left bool) (int, error) {
	s.lock.Lock()
	defer s.lock.Unlock()

	l, exists, err := s.getList(key)
	if err != nil {
		return 0, err
	}
	if !exists {
		l = &list{}
		s.data[key] = l
	}

	if left {
		for _, v := range values {
			l.pushFront(v)
		}
	} else {
		for _, v := range values {
			l.pushBack(v)
		}
	}

	return l.n, nil
}

func (s *Store) Get(key string) (string, bool, error) {
	s.lock.RLock()
	value, ok := s.data[key]
	expireTime := s.expires[key]
	s.lock.RUnlock()

	if !ok {
		return "", false, nil
	}

	if expired(expireTime, s.now()) {
		s.lock.Lock()
		s.expireIfNeeded(key)
		s.lock.Unlock()
		return "", false, nil
	}

	str, isString := value.(string)
	if !isString {
		return "", false, ErrWrongType
	}
	return str, true, nil
}

func (s *Store) getList(key string) (l *list, exists bool, err error) {
	s.expireIfNeeded(key)

	value, ok := s.data[key]
	if !ok {
		return nil, false, nil
	}

	l, isList := value.(*list)
	if !isList {
		return nil, true, ErrWrongType
	}

	return l, true, nil
}

func (s *Store) Exists(key string) bool {
	s.lock.Lock()
	defer s.lock.Unlock()

	s.expireIfNeeded(key)
	_, ok := s.data[key]
	return ok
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
		str, isString := val.(string)
		if !isString {
			return 0, ErrWrongType
		}
		parsed, err := strconv.ParseInt(str, 10, 64)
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

func (s *Store) Pop(key string, left bool) (string, bool, error) {
	s.lock.Lock()
	defer s.lock.Unlock()

	l, exists, err := s.getList(key)
	if err != nil {
		return "", false, err
	}
	if !exists {
		return "", false, nil
	}

	var pop string
	if left {
		pop = l.popFront()
	} else {
		pop = l.popBack()
	}

	if l.n == 0 {
		delete(s.data, key)
		delete(s.expires, key)
	}
	return pop, true, nil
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

func (s *Store) Len(key string) (int, error) {
	s.lock.Lock()
	defer s.lock.Unlock()

	l, exists, err := s.getList(key)
	if err != nil || !exists {
		return 0, err
	}

	return l.n, nil
}

func (s *Store) Range(key string, start, stop int) ([]string, error) {
	s.lock.Lock()
	defer s.lock.Unlock()

	l, exists, err := s.getList(key)
	if err != nil || !exists {
		return []string{}, err
	}

	if start < 0 {
		start += l.n
		if start < 0 {
			start = 0
		}
	}
	if stop < 0 {
		stop += l.n
	}
	if stop >= l.n {
		stop = l.n - 1
	}
	if start > stop || start >= l.n {
		return []string{}, nil
	}

	len := stop - start + 1
	res := make([]string, len)
	for i := 0; i < len; i++ {
		res[i] = l.buf[l.at(start+i)]
	}
	return res, nil
}

func NewStore() *Store {
	return &Store{
		data:    make(map[string]any),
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

// gets index for the ith element
func (l *list) at(i int) int {
	return (l.head + i) % len(l.buf)
}

// doubles storage, recopies elements so the list starts at 0
func (l *list) grow() {
	nb := make([]string, max(8, 2*len(l.buf)))
	for i := range l.n {
		nb[i] = l.buf[l.at(i)]
	}
	l.buf = nb
	l.head = 0
}

// pushes element to the back of the list
func (l *list) pushBack(v string) {
	if l.n == len(l.buf) {
		l.grow()
	}

	l.buf[l.at(l.n)] = v
	l.n++
}

// pushes element to the front of the list
func (l *list) pushFront(v string) {
	if l.n == len(l.buf) {
		l.grow()
	}

	l.head--
	if l.head < 0 {
		l.head += len(l.buf)
	}

	l.buf[l.head] = v
	l.n++
}

func (l *list) popFront() string {
	popped := l.buf[l.head]
	l.buf[l.head] = ""
	l.n--
	l.head = (l.head + 1) % len(l.buf)
	return popped
}

func (l *list) popBack() string {
	popped := l.buf[l.at(l.n-1)]
	l.buf[l.at(l.n-1)] = ""
	l.n--
	return popped
}
