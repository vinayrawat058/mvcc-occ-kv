package mvcc

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"strconv"
	"sync"
	"testing"
	"time"
)

func TestHLCMonotonic(t *testing.T) {
	var c HLC
	prev := c.Now()
	for range 10000 {
		next := c.Now()
		if !prev.Less(next) {
			t.Fatalf("clock went backwards: %v then %v", prev, next)
		}
		prev = next
	}
	future := Timestamp{Wall: prev.Wall + int64(time.Hour)}
	c.Update(future)
	if got := c.Now(); !future.Less(got) {
		t.Fatalf("Now() = %v after Update(%v), want later", got, future)
	}
}

func TestSnapshotRead(t *testing.T) {
	s := NewStorage()
	// Inserted out of order on purpose: put must keep versions sorted.
	s.put("alice", []byte("70"), Timestamp{Wall: 14})
	s.put("alice", []byte("100"), Timestamp{Wall: 5})
	s.put("alice", []byte("20"), Timestamp{Wall: 18})

	cases := []struct {
		readAt int64
		want   string
		found  bool
	}{
		{1, "", false},
		{5, "100", true},
		{10, "100", true},
		{14, "70", true},
		{15, "70", true},
		{99, "20", true},
	}
	for _, c := range cases {
		v, ok, err := s.Get("alice", Timestamp{Wall: c.readAt})
		if err != nil || ok != c.found || string(v) != c.want {
			t.Errorf("Get at t%d = (%q, %v, %v), want (%q, %v, nil)", c.readAt, v, ok, err, c.want, c.found)
		}
	}
}

func TestReadBlockedByIntent(t *testing.T) {
	s := NewStorage()
	s.put("alice", []byte("100"), Timestamp{Wall: 5})
	s.writeIntents["alice"] = Intent{TxnID: 1, Value: []byte("70")}
	if _, _, err := s.Get("alice", Timestamp{Wall: 10}); err != ErrIntent {
		t.Fatalf("Get with pending intent: err = %v, want ErrIntent", err)
	}
}

// getInt reads key as an integer; a missing key reads as 0.
func getInt(tx *Txn, key string) (int, error) {
	v, _, err := tx.Get(key)
	if err != nil {
		return 0, err
	}
	n, _ := strconv.Atoi(string(v))
	return n, nil
}

func putInt(tx *Txn, key string, n int) { tx.Put(key, []byte(strconv.Itoa(n))) }

func TestConflictAborts(t *testing.T) {
	db := NewDB(2)
	t1, t2 := db.Begin(), db.Begin()
	for _, tx := range []*Txn{t1, t2} {
		n, _ := getInt(tx, "x")
		putInt(tx, "x", n+1)
	}
	if err := t1.Commit(); err != nil {
		t.Fatalf("first commit: %v", err)
	}
	if err := t2.Commit(); !errors.Is(err, ErrConflict) {
		t.Fatalf("second commit: err = %v, want ErrConflict", err)
	}
}

func TestNoLostUpdates(t *testing.T) {
	db := NewDB(2)
	const n = 50
	var wg sync.WaitGroup
	for range n {
		wg.Go(func() {
			db.Run(func(tx *Txn) error {
				c, err := getInt(tx, "counter")
				putInt(tx, "counter", c+1)
				return err
			})
		})
	}
	wg.Wait()
	db.Run(func(tx *Txn) error {
		if c, _ := getInt(tx, "counter"); c != n {
			t.Fatalf("counter = %d, want %d", c, n)
		}
		return nil
	})
}

func TestBankTransfersConserveTotal(t *testing.T) {
	const accounts, start = 10, 100
	db := NewDB(3)
	acct := func(i int) string { return fmt.Sprintf("acct%d", i) }
	total := func() (sum int) {
		db.Run(func(tx *Txn) error {
			sum = 0
			for i := range accounts {
				n, err := getInt(tx, acct(i))
				if err != nil {
					return err
				}
				sum += n
			}
			return nil
		})
		return sum
	}
	db.Run(func(tx *Txn) error {
		for i := range accounts {
			putInt(tx, acct(i), start)
		}
		return nil
	})

	done := make(chan struct{})
	var auditor sync.WaitGroup
	auditor.Go(func() {
		for {
			select {
			case <-done:
				return
			default:
				if got := total(); got != accounts*start {
					t.Errorf("audit saw total %d mid-run, want %d", got, accounts*start)
				}
			}
		}
	})

	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 100 {
				from, to, amt := acct(rand.N(accounts)), acct(rand.N(accounts)), rand.N(20)
				if from == to {
					continue
				}
				db.Run(func(tx *Txn) error {
					a, err1 := getInt(tx, from)
					b, err2 := getInt(tx, to)
					if err := errors.Join(err1, err2); err != nil {
						return err
					}
					putInt(tx, from, a-amt)
					putInt(tx, to, b+amt)
					return nil
				})
			}
		})
	}
	wg.Wait()
	close(done)
	auditor.Wait()
	if got := total(); got != accounts*start {
		t.Fatalf("final total = %d, want %d", got, accounts*start)
	}
}

// Two doctors are on call (x=1, y=1). Each checks that both are on call and
// then takes themselves off. Snapshot isolation alone lets both commit,
// leaving nobody on call; read validation must abort one of them.
func TestNoWriteSkew(t *testing.T) {
	db := NewDB(2)
	db.Run(func(tx *Txn) error {
		putInt(tx, "x", 1)
		putInt(tx, "y", 1)
		return nil
	})
	goOffCall := func(tx *Txn, me string) {
		x, _ := getInt(tx, "x")
		y, _ := getInt(tx, "y")
		if x+y == 2 {
			putInt(tx, me, 0)
		}
	}
	t1, t2 := db.Begin(), db.Begin()
	goOffCall(t1, "x")
	goOffCall(t2, "y")
	if t1.Commit() == nil && t2.Commit() == nil {
		t.Fatal("both txns committed: write skew left nobody on call")
	}
}
