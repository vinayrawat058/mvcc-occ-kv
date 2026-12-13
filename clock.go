// Package mvcc is a small distributed key-value store using MVCC for
// snapshot reads and OCC (validate at commit) for serializable transactions.
package mvcc

import (
	"sync"
	"time"
)

// Timestamp is a hybrid logical clock reading: physical wall time plus a
// logical counter that orders events within the same wall-clock tick.
type Timestamp struct {
	Wall    int64
	Logical int32
}

func (t Timestamp) Less(o Timestamp) bool {
	if t.Wall != o.Wall {
		return t.Wall < o.Wall
	}
	return t.Logical < o.Logical
}

// HLC hands out monotonically increasing timestamps without requiring
// perfectly synchronized clocks across nodes.
type HLC struct {
	mu   sync.Mutex
	last Timestamp
}

// Now returns a timestamp greater than any previously returned or observed.
func (c *HLC) Now() Timestamp {
	c.mu.Lock()
	defer c.mu.Unlock()
	if wall := time.Now().UnixNano(); wall > c.last.Wall {
		c.last = Timestamp{Wall: wall}
	} else {
		c.last.Logical++
	}
	return c.last
}

// Update merges a timestamp received from another node, so later Now()
// calls are ordered after it.
func (c *HLC) Update(remote Timestamp) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.last.Less(remote) {
		c.last = remote
	}
}
