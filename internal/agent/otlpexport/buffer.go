// SPDX-License-Identifier: MIT

package otlpexport

import (
	"errors"
	"log/slog"
	"sync"

	"github.com/JohanLindvall/diskqueue"

	"github.com/JohanLindvall/kubescrape/internal/logdedupe"
	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// Buffer is one signal's durable queue. diskqueue latches a failed fsync (every later
// Add, commit and Sync returns ErrIO) and its documented recovery is close-and-reopen;
// recover does that, guarded so enqueue and drain never race the swap.
type Buffer struct {
	mu   sync.RWMutex
	q    *diskqueue.Queue[[]byte]
	rd   *diskqueue.Reader[[]byte]
	dir  string
	opts diskqueue.Options
	// closed latches a DELIBERATE Close, which otherwise looks like a dead handle (both
	// answer ErrClosed). Without it a producer that outlives the budgeted shutdown join
	// makes recover reopen the queue, with a flock and a segment nothing will close.
	closed bool
	// kind and log let recover report what its reopen cost. Set by NewBuffered.
	kind string
	log  *slog.Logger
	// reopenWarns throttles the failed-reopen line, which repeats at the producers'
	// rate while the handle stays dead.
	reopenWarns logdedupe.Throttle
}

// marshalBytes/unmarshalBytes are the identity codec. unmarshalBytes ALIASES the
// reader's buffer, valid until that reader's next read, so the drain goroutine must
// finish with a reserved payload before it touches the queue again.
func marshalBytes(dst []byte, v []byte) ([]byte, error) { return append(dst, v...), nil }
func unmarshalBytes(data []byte) ([]byte, error)        { return data, nil }

// OpenBuffer opens (or creates) one signal's queue directory. maxBytes caps the
// undelivered backlog (0 = uncapped).
func OpenBuffer(dir string, maxBytes int64) (*Buffer, error) {
	opts := diskqueue.Options{
		MaxBytes:     maxBytes,
		MaxSegments:  -1, // unbounded: a count cap would bind behind MaxBytes' back
		MaxOpenFiles: 8,  // a deep backlog must not hold an fd per segment
	}
	q, err := diskqueue.New[[]byte](dir, marshalBytes, unmarshalBytes, opts)
	if err != nil {
		return nil, err
	}
	return &Buffer{q: q, rd: q.NewReader(), dir: dir, opts: opts}, nil
}

// handles returns the current queue/reader pair; recover swaps them.
func (b *Buffer) handles() (*diskqueue.Queue[[]byte], *diskqueue.Reader[[]byte]) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.q, b.rd
}

// retired reports whether recover replaced q, or Close retired it. The read lock waits
// out a recover that is mid-swap.
func (b *Buffer) retired(q *diskqueue.Queue[[]byte]) bool {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.closed || b.q != q
}

func (b *Buffer) add(data []byte) error {
	q, _ := b.handles()
	err := q.Add(data)
	// queueDead, not ErrIO alone: a handle closed under a concurrent enqueue is just as
	// dead, and without the reopen the buffer would refuse forever.
	if queueDead(err) {
		b.recover(q)
	}
	return err
}

// Bytes is the undelivered backlog in bytes, in-flight reservations included.
func (b *Buffer) Bytes() int64 { return b.stats().BacklogBytes }

func (b *Buffer) stats() diskqueue.Stats {
	q, _ := b.handles()
	return q.Stats()
}

// rewindQ returns in-flight (reserved, uncommitted) records to the queue. It takes the
// handle the CALLER observed: the reservation belongs to that queue, not to whichever
// one recover has installed since.
func (b *Buffer) rewindQ(q *diskqueue.Queue[[]byte]) {
	if _, err := q.Rewind(); err != nil && queueDead(err) {
		b.recover(q)
	}
}

// Close flushes and closes the queue; a latched I/O failure surfaces in its error.
func (b *Buffer) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.closed = true // see Buffer.closed
	return b.q.Close()
}

// recover replaces a queue that queueDead reported, per diskqueue's close-and-reopen
// contract. prev guards the swap: a caller that loses the race sees b.q already
// replaced and does nothing. If the reopen fails the closed queue stays in place, so
// its ErrClosed retries the reopen at the callers' own cadence.
func (b *Buffer) recover(prev *diskqueue.Queue[[]byte]) {
	lost, reopenErr := b.swap(prev)
	// Log only with b.mu released: every enqueue, drain iteration and stats gauge takes
	// it through handles(), and a blocked stderr write under the write lock would stall
	// every producer.
	if reopenErr != nil {
		if b.log != nil && b.reopenWarns.Allow(bufferWarnEvery) {
			b.log.Error("the disk buffer could not be reopened after an I/O failure; this signal has no durability "+
				"until it can be, and each retry happens on the next enqueue or drain",
				"signal", b.kind, "dir", b.dir, "error", reopenErr)
		}
		return
	}
	if lost > 0 && b.log != nil {
		b.log.Error("disk buffer lost data to damage discovered while recovering from an I/O failure",
			"signal", b.kind, "bytesLost", lost)
	}
}

// swap is recover's critical section. It returns what happened so that recover can log
// with the lock released; kind, dir and log are immutable after NewBuffered, so recover
// may read them outside it.
func (b *Buffer) swap(prev *diskqueue.Queue[[]byte]) (lost uint64, reopenErr error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed || b.q != prev {
		return 0, nil
	}
	_ = b.q.Close()
	q, err := diskqueue.New[[]byte](b.dir, marshalBytes, unmarshalBytes, b.opts)
	if err != nil {
		return 0, err
	}
	b.q = q
	b.rd = q.NewReader()
	// A reopen runs diskqueue's recovery scan again, and what it drops is loss that
	// must be counted as at startup.
	if b.kind != "" {
		st := q.Stats()
		if n := truncatedBytes(st); n > 0 {
			obs.BufferTruncated.WithLabelValues(b.kind).Add(float64(n))
			lost = n
		}
	}
	return lost, nil
}

// truncatedBytes is what a queue's recovery scan dropped or truncated away: data no
// drain will ever see.
func truncatedBytes(st diskqueue.Stats) uint64 {
	return st.LostBytes + st.ForeignBytes + st.DiscardedBytes
}

// queueDead reports an error that poisons the queue handle.
func queueDead(err error) bool {
	return errors.Is(err, diskqueue.ErrIO) || errors.Is(err, diskqueue.ErrClosed)
}
