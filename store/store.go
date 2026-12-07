package store

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type Store struct {
	data      map[string]*entry
	expires   map[string]time.Time
	lock      sync.RWMutex
	now       func() time.Time
	stop      chan struct{}
	closeOnce sync.Once

	// used is the estimated size of everything in data.
	used      int64
	evicted   int64 // keys removed by Evict since startup
	maxmemory int64 // 0 means unlimited
	policy    Policy
	samples   int // keys Evict compares per eviction
}

// entry is one key's value plus the bookkeeping for maxmemory.
type entry struct {
	value any   // string or *list
	size  int64 // this entry's share of Store.used
	// lastAccess is unix milliseconds from s.now(). It is atomic because GET
	// updates it while holding only the read lock, so several readers may
	// write it at once.
	lastAccess atomic.Int64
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

// Eviction policy.
type Policy int

const (
	NoEviction Policy = iota // reject the write with ErrOOM
	AllKeysLRU               // evict least recently used keys until it fits
)

func (p Policy) String() string {
	if p == AllKeysLRU {
		return "allkeys-lru"
	}
	return "noeviction"
}

func ParsePolicy(s string) (Policy, error) {
	switch strings.ToLower(s) {
	case "noeviction":
		return NoEviction, nil
	case "allkeys-lru":
		return AllKeysLRU, nil
	}
	return 0, fmt.Errorf("unknown maxmemory-policy %q (want noeviction or allkeys-lru)", s)
}

// Memory estimate.
const (
	EntryOverhead = 64
	ItemOverhead  = 16
)

// sampleSize is how many keys Evict compares per eviction (Redis default: 5).
const sampleSize = 5

var (
	ErrNotInteger = errors.New("ERR value is not an integer or out of range")
	ErrOverflow   = errors.New("ERR increment or decrement would overflow")
	ErrWrongType  = errors.New("WRONGTYPE Operation against a key holding the wrong kind of value")
	ErrOOM        = errors.New("OOM command not allowed when used memory > 'maxmemory'.")
)

// sizeOf is the estimated memory of key holding value.
func sizeOf(key string, value any) int64 {
	n := int64(EntryOverhead + len(key))
	switch v := value.(type) {
	case string:
		n += int64(len(v))
	case *list:
		for i := range v.n {
			n += int64(len(v.buf[v.at(i)]) + ItemOverhead)
		}
	}
	return n
}

// resize sets e's size and keeps s.used in step. Caller holds the lock.
func (s *Store) resize(e *entry, size int64) {
	s.used += size - e.size
	e.size = size
}

// deleteKey removes key from data and expires and subtracts its size.
func (s *Store) deleteKey(key string) {
	if e, ok := s.data[key]; ok {
		s.used -= e.size
	}
	delete(s.data, key)
	delete(s.expires, key)
}

// touch records an access to e for LRU. It's safe under RLock. It only stores
// when the ms has changed, so hot key readers don't all write the same cache line.
func (s *Store) touch(e *entry) {
	if s.maxmemory == 0 {
		return
	}
	now := s.now().UnixMilli()
	if e.lastAccess.Load() != now {
		e.lastAccess.Store(now)
	}
}

// SetMaxMemory sets the memory limit (0 = unlimited) and policy.
func (s *Store) SetMaxMemory(limit int64, policy Policy) {
	s.maxmemory = limit
	s.policy = policy
}

// Evict makes room for a write of need bytes. With no limit, or room, it does nothing.
// Under noeviction, or if need is over the limit, it returns ErrOOM. Under allkeys-lru
// it deletes keys until the write fits, and returns them so the caller can log them as DEL.
func (s *Store) Evict(need int64) ([]string, error) {
	if s.maxmemory == 0 {
		return nil, nil
	}
	s.lock.Lock()
	defer s.lock.Unlock()

	if s.used+need <= s.maxmemory {
		return nil, nil
	}
	if s.policy == NoEviction || need > s.maxmemory {
		return nil, ErrOOM
	}

	var evicted []string
	// used is 0 when data is empty, and need <= maxmemory, so this ends.
	for s.used+need > s.maxmemory {
		key := s.lruCandidate()
		s.deleteKey(key)
		evicted = append(evicted, key)
	}
	s.evicted += int64(len(evicted))
	return evicted, nil
}

// lruCandidate returns the least recently used of up to s.samples keys.
func (s *Store) lruCandidate() string {
	var oldest string
	var oldestAt int64 = math.MaxInt64
	i := 0
	for key, e := range s.data {
		if at := e.lastAccess.Load(); at < oldestAt {
			oldest, oldestAt = key, at
		}
		i++
		if i == s.samples {
			break
		}
	}
	return oldest
}

// DBSize returns the number of keys, including expired keys not yet removed.
func (s *Store) DBSize() int {
	s.lock.RLock()
	defer s.lock.RUnlock()
	return len(s.data)
}

// MemoryInfo reports the memory estimate, the limit and policy, and how many
// keys have been evicted.
func (s *Store) MemoryInfo() (used, maxmemory int64, policy Policy, evicted int64) {
	s.lock.RLock()
	defer s.lock.RUnlock()
	return s.used, s.maxmemory, s.policy, s.evicted
}

// Flush deletes every key. The evicted counter is kept.
func (s *Store) Flush() {
	s.lock.Lock()
	defer s.lock.Unlock()
	s.data = make(map[string]*entry)
	s.expires = make(map[string]time.Time)
	s.used = 0
}

// Record is one key in a Snapshot.
type Record struct {
	Key      string
	Str      string
	List     []string
	ExpireAt time.Time
}

// Snapshot copies every unexpired key. Strings are shared (immutable); list
// items are copied. The caller must stop writes for a consistent snapshot.
func (s *Store) Snapshot() []Record {
	s.lock.RLock()
	defer s.lock.RUnlock()

	now := s.now()
	recs := make([]Record, 0, len(s.data))
	for key, e := range s.data {
		exp := s.expires[key]
		if expired(exp, now) {
			continue
		}
		r := Record{Key: key, ExpireAt: exp}
		switch v := e.value.(type) {
		case string:
			r.Str = v
		case *list:
			r.List = make([]string, v.n)
			for i := range v.n {
				r.List[i] = v.buf[v.at(i)]
			}
		}
		recs = append(recs, r)
	}
	return recs
}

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
	s.store(key, value)
	return expireAt
}

// store puts value at key, reusing the existing entry if there is one, and
// updates the memory estimate and access time.
func (s *Store) store(key string, value any) *entry {
	e, ok := s.data[key]
	if !ok {
		e = &entry{}
		s.data[key] = e
	}
	e.value = value
	s.resize(e, sizeOf(key, value))
	s.touch(e)
	return e
}

func (s *Store) Push(key string, values []string, left bool) (int, error) {
	s.lock.Lock()
	defer s.lock.Unlock()

	e, l, err := s.getList(key)
	if err != nil {
		return 0, err
	}
	if e == nil {
		l = &list{}
		e = s.store(key, l)
	}

	added := int64(0)
	for _, v := range values {
		if left {
			l.pushFront(v)
		} else {
			l.pushBack(v)
		}
		added += int64(len(v) + ItemOverhead)
	}
	s.resize(e, e.size+added)
	s.touch(e)

	return l.n, nil
}

func (s *Store) Get(key string) (string, bool, error) {
	s.lock.RLock()
	e, ok := s.data[key]
	var value any
	if ok {
		// Copy the value while holding the lock: a SET reuses the entry and
		// rewrites e.value under the write lock.
		value = e.value
		s.touch(e)
	}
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

// getList returns key's entry and list, or a nil entry if no key
func (s *Store) getList(key string) (*entry, *list, error) {
	s.expireIfNeeded(key)

	e, ok := s.data[key]
	if !ok {
		return nil, nil, nil
	}

	l, isList := e.value.(*list)
	if !isList {
		return nil, nil, ErrWrongType
	}

	return e, l, nil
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
	if e, ok := s.data[key]; ok {
		str, isString := e.value.(string)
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
	s.store(key, strconv.FormatInt(n, 10))
	return n, nil
}

func (s *Store) Remove(key string) bool {
	s.lock.Lock()
	defer s.lock.Unlock()

	s.expireIfNeeded(key)

	if _, ok := s.data[key]; ok {
		s.deleteKey(key)
		return true
	}

	return false
}

func (s *Store) Pop(key string, left bool) (string, bool, error) {
	s.lock.Lock()
	defer s.lock.Unlock()

	e, l, err := s.getList(key)
	if err != nil {
		return "", false, err
	}
	if e == nil {
		return "", false, nil
	}

	var pop string
	if left {
		pop = l.popFront()
	} else {
		pop = l.popBack()
	}

	if l.n == 0 {
		s.deleteKey(key)
	} else {
		s.resize(e, e.size-int64(len(pop)+ItemOverhead))
		s.touch(e)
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
		s.deleteKey(key)
		return true
	}
	return false
}

func (s *Store) Len(key string) (int, error) {
	s.lock.Lock()
	defer s.lock.Unlock()

	e, l, err := s.getList(key)
	if err != nil || e == nil {
		return 0, err
	}

	s.touch(e)
	return l.n, nil
}

func (s *Store) Range(key string, start, stop int) ([]string, error) {
	s.lock.Lock()
	defer s.lock.Unlock()

	e, l, err := s.getList(key)
	if err != nil || e == nil {
		return []string{}, err
	}
	s.touch(e)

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
		data:    make(map[string]*entry),
		expires: make(map[string]time.Time),
		now:     time.Now,
		samples: sampleSize,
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
