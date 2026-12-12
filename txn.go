package mvcc

import (
	"errors"
	"hash/fnv"
	"sync/atomic"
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
	panic("TODO")
}

// Get returns the txn's own buffered write if present, otherwise the
// snapshot value at startTS, and records key in the read set.
func (t *Txn) Get(key string) ([]byte, bool, error) {
	panic("TODO")
}

func (t *Txn) Put(key string, value []byte) {
	panic("TODO")
}

// Commit places intents on every written key, validates every read key,
// then takes a commitTS and resolves all intents. Any failure aborts the
// txn, removes its intents, and returns ErrConflict.
func (t *Txn) Commit() error {
	panic("TODO")
}

// Run executes fn in a new transaction, retrying on ErrConflict.
func (db *DB) Run(fn func(*Txn) error) error {
	panic("TODO")
}
