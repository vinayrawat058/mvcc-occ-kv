package mvcc

import (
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

func TestConflictAborts(t *testing.T) {
	t.Skip("TODO: two txns read and write the same key; one commits, the other gets ErrConflict")
}

func TestNoLostUpdates(t *testing.T) {
	t.Skip("TODO: N goroutines increment one counter via db.Run; final value is N")
}

func TestBankTransfersConserveTotal(t *testing.T) {
	t.Skip("TODO: concurrent transfers across accounts on different nodes; total balance is unchanged")
}

func TestNoWriteSkew(t *testing.T) {
	t.Skip("TODO: two txns each read x and y and write one of them; both cannot commit")
}
