# mvcc-occ-kv

This is a small key value store written in Go that I built to really understand how modern distributed databases let thousands of transactions run at the same time without stepping on each other. It combines two ideas that sit at the heart of systems like CockroachDB, TiDB and Google's Percolator: multiversion concurrency control (MVCC) and optimistic concurrency control (OCC). The whole thing is under 300 lines of code, so you can read it in one sitting.

## The problem it solves

Picture a bank. Alice has $100 and two transactions touch her account at the same moment. One adds $50, the other takes away $30. If both read $100 before either one writes, the second write wipes out the first, and Alice ends up with the wrong balance. Databases call this a lost update. A related problem shows up when a report adds up every account while a transfer is halfway done and ends up counting the same money twice.

The obvious fix is to lock everything you touch, but locks make people wait in line, readers end up blocking writers, and once your data is spread across many machines you also have to worry about deadlocks that span the network. This project shows the alternative that real systems use.

## How it works

Nothing is ever overwritten. Every time a key is written, a new version is added with a timestamp, and the old versions stay around. When a transaction starts, it gets a start time, and every read returns the newest version that existed at that moment. That gives each transaction a frozen, consistent picture of the database (a snapshot), and it means readers never block writers and writers never block readers. That part is MVCC.

Writes are not applied right away. A transaction keeps its writes in a private scratchpad and remembers every key it read. Only when it tries to commit does it check whether anyone changed something it read after it started. If nobody did, its writes become real. If somebody did, the transaction throws its work away and tries again from the start with a fresh snapshot. That part is OCC. It is called optimistic because it assumes conflicts are rare and only pays a price when one actually happens.

To make the commit itself safe, a transaction first places a small marker called a write intent on every key it wants to write. Placing an intent is a compare and swap: it only succeeds if nobody else holds an intent on that key and nobody has written it since the transaction began. Once all intents are placed and every read has been checked, the transaction takes a commit time and turns all of its intents into real versions together. If anything fails along the way, it removes its intents and nothing it wrote ever becomes visible.

Keys are spread across several storage nodes, so a single transaction can touch data on more than one node and still commit all or nothing. Timestamps come from a hybrid logical clock, which combines wall clock time with a counter so that timestamps never go backwards even when the system clock misbehaves.

## What is in the repository

`clock.go` holds the hybrid logical clock that hands out timestamps.

`storage.go` is a single storage node. It keeps every version of every key, serves snapshot reads, and handles placing, checking and resolving write intents.

`txn.go` is the transaction layer. It lets you begin a transaction, read and write keys, commit, and automatically retry when a conflict happens.

`main_test.go` holds the tests that prove the whole thing behaves correctly under real concurrency.

## Using it

```go
db := mvcc.NewDB(3) // three storage nodes

err := db.Run(func(tx *mvcc.Txn) error {
	balance, _, err := tx.Get("alice")
	if err != nil {
		return err
	}
	tx.Put("alice", newBalance(balance))
	return nil
})
```

`Run` starts a transaction, calls your function, and commits. If the commit loses a race with another transaction, `Run` quietly retries your function with a fresh snapshot until it succeeds, so your code never has to deal with conflicts directly.

## Running the tests

You need Go 1.27 or newer.

```
go test -v ./...
```

The tests check that the clock never goes backwards, that reads see the right version for their snapshot, that two conflicting transactions cannot both commit, that fifty goroutines incrementing the same counter at once end up with exactly fifty, and that hundreds of concurrent bank transfers spread across three nodes never create or destroy a single dollar, even while an auditor keeps adding up every account in the middle of the run. There is also a test for write skew, the classic case where two doctors each see that the other is on call and both go home. Snapshots alone would let that happen, and the read check at commit time is what stops it.

## What it leaves out

This is a learning project, so it keeps things simple on purpose. All nodes live in one process and share a single clock, so there is no real network between them. Old versions are never cleaned up, keys cannot be deleted, and if the process crashed in the middle of a commit, leftover intents would never be resolved. Real systems handle each of these, and they would make good next steps for anyone who wants to keep going.
