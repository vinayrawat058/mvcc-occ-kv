package mvcc

import (
	"errors"
	"hash/fnv"
	"math/rand/v2"
	"sync/atomic"
	"time"
)

var ErrConflict = errors.New("mvcc: transaction aborted due to conflict")

// DB coordinates transactions across several Storage nodes (shards).
type DB struct {
	nodes  []*Storage
	clock  HLC
	nextID atomic.Uint64
}

func NewDB(numNodes int) *DB {
	db := &DB{}
	for range numNodes {
		db.nodes = append(db.nodes, NewStorage())
	}
	return db
}

func (db *DB) node(key string) *Storage {
	h := fnv.New32a()
	h.Write([]byte(key))
	return db.nodes[h.Sum32()%uint32(len(db.nodes))]
}

// Txn reads from the snapshot at startTS and buffers writes until Commit.
type Txn struct {
	db       *DB
	id       uint64
	startTS  Timestamp
	readSet  map[string]struct{}
	writeSet map[string][]byte
}

func (db *DB) Begin() *Txn {
	return &Txn{
		db:       db,
		id:       db.nextID.Add(1),
		startTS:  db.clock.Now(),
		readSet:  map[string]struct{}{},
		writeSet: map[string][]byte{},
	}
}

// Get returns the txn's own buffered write if present, otherwise the
// snapshot value at startTS, and records key in the read set.
func (t *Txn) Get(key string) ([]byte, bool, error) {
	if v, ok := t.writeSet[key]; ok {
		return v, true, nil
	}
	t.readSet[key] = struct{}{}
	v, ok, err := t.db.node(key).Get(key, t.startTS)
	if errors.Is(err, ErrIntent) {
		return nil, false, ErrConflict
	}
	return v, ok, err
}

func (t *Txn) Put(key string, value []byte) {
	t.writeSet[key] = value
}

// Commit places intents on every written key, validates every read key,
// then takes a commitTS and resolves all intents. Any failure aborts the
// txn, removes its intents, and returns ErrConflict.
//
// Read-only txns commit without validation: their snapshot is already
// consistent, so they never abort at commit.
func (t *Txn) Commit() error {
	if len(t.writeSet) == 0 {
		return nil
	}
	for k, v := range t.writeSet {
		if !t.db.node(k).WriteIntent(k, t.id, t.startTS, v) {
			t.abort()
			return ErrConflict
		}
	}
	for k := range t.readSet {
		if !t.db.node(k).ValidateRead(k, t.startTS, t.id) {
			t.abort()
			return ErrConflict
		}
	}
	commitTS := t.db.clock.Now()
	for k := range t.writeSet {
		t.db.node(k).ResolveIntent(k, t.id, commitTS, true)
	}
	return nil
}

func (t *Txn) abort() {
	for k := range t.writeSet {
		t.db.node(k).ResolveIntent(k, t.id, Timestamp{}, false)
	}
}

// Run executes fn in a new transaction, retrying on ErrConflict with a
// short random backoff so competing txns don't keep colliding.
func (db *DB) Run(fn func(*Txn) error) error {
	for {
		t := db.Begin()
		err := fn(t)
		if err == nil {
			err = t.Commit()
		}
		if !errors.Is(err, ErrConflict) {
			return err
		}
		time.Sleep(rand.N(100 * time.Microsecond))
	}
}
