package mvcc

import (
	"errors"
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
	panic("TODO")
}

// ValidateRead reports whether key is unchanged since startTS: no version
// newer than startTS and no intent from a transaction other than txnID.
func (s *Storage) ValidateRead(key string, startTS Timestamp, txnID uint64) bool {
	panic("TODO")
}

// WriteIntent is a compare-and-swap: it places an intent for txnID only if
// the key has no other intent and no version newer than startTS.
func (s *Storage) WriteIntent(key string, txnID uint64, startTS Timestamp, value []byte) bool {
	panic("TODO")
}

// ResolveIntent removes txnID's intent on key. If commit is true, the
// intent's value becomes a new version at commitTS.
func (s *Storage) ResolveIntent(key string, txnID uint64, commitTS Timestamp, commit bool) {
	panic("TODO")
}
