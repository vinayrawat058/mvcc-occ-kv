package mvcc

import "testing"

func TestSnapshotRead(t *testing.T) {
	t.Skip("TODO: a txn does not see writes committed after its startTS")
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
