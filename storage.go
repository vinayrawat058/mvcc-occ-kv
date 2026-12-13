package mvcc

import (
	"errors"
	"slices"
	"sort"
	"sync"
)

// ErrIntent means the key has an uncommitted write from another transaction,
// so its value at the requested timestamp is not yet known.
var ErrIntent = errors.New("mvcc: key has a pending write intent")

type VersionedValue struct {
	Value []byte
	TS    Timestamp
}

// Intent is a provisional write: it acts as a lock on the key until the
// owning transaction commits or aborts.
type Intent struct {
	TxnID uint64
	Value []byte
}

// Storage is one node's versioned engine.
type Storage struct {
	mu           sync.Mutex
	versions     map[string][]VersionedValue // sorted by TS, oldest first
	writeIntents map[string]Intent
}

func NewStorage() *Storage {
	return &Storage{versions: map[string][]VersionedValue{}, writeIntents: map[string]Intent{}}
}

// Get returns the newest committed version with TS <= readTS. It returns
// ErrIntent if another transaction holds an intent on key.
func (s *Storage) Get(key string, readTS Timestamp) ([]byte, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.writeIntents[key]; ok {
		return nil, false, ErrIntent
	}
	vs := s.versions[key]
	for i := len(vs) - 1; i >= 0; i-- {
		if !readTS.Less(vs[i].TS) {
			return vs[i].Value, true, nil
		}
	}
	return nil, false, nil
}

// put inserts a committed version of key, keeping versions sorted by TS.
// The caller must hold s.mu.
func (s *Storage) put(key string, value []byte, ts Timestamp) {
	vs := s.versions[key]
	i := sort.Search(len(vs), func(i int) bool { return ts.Less(vs[i].TS) })
	s.versions[key] = slices.Insert(vs, i, VersionedValue{Value: value, TS: ts})
}

// ValidateRead reports whether key is unchanged since startTS: no version
// newer than startTS and no intent from a transaction other than txnID.
func (s *Storage) ValidateRead(key string, startTS Timestamp, txnID uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return !s.changedSince(key, startTS, txnID)
}

// WriteIntent is a compare-and-swap: it places an intent for txnID only if
// the key has no other intent and no version newer than startTS.
func (s *Storage) WriteIntent(key string, txnID uint64, startTS Timestamp, value []byte) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.changedSince(key, startTS, txnID) {
		return false
	}
	s.writeIntents[key] = Intent{TxnID: txnID, Value: value}
	return true
}

// ResolveIntent removes txnID's intent on key. If commit is true, the
// intent's value becomes a new version at commitTS.
func (s *Storage) ResolveIntent(key string, txnID uint64, commitTS Timestamp, commit bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	in, ok := s.writeIntents[key]
	if !ok || in.TxnID != txnID {
		return
	}
	delete(s.writeIntents, key)
	if commit {
		s.put(key, in.Value, commitTS)
	}
}

// changedSince reports whether another txn holds an intent on key or a
// version newer than ts exists. The caller must hold s.mu.
func (s *Storage) changedSince(key string, ts Timestamp, txnID uint64) bool {
	if in, ok := s.writeIntents[key]; ok && in.TxnID != txnID {
		return true
	}
	vs := s.versions[key]
	return len(vs) > 0 && ts.Less(vs[len(vs)-1].TS)
}
