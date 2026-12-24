// SPDX-License-Identifier: MIT

package server

import (
	"context"
	"errors"
	"sync"
	"time"
)

// secretReadTimeout bounds one Secret read. It must stay below what an agent
// allows a credential refresh, half its -scrape-timeout (15s by default), or the
// agent gives up before this service can report and cache a hung API server.
const secretReadTimeout = 5 * time.Second

// errCallerLeft reports that the request ended before its Secret read did.
var errCallerLeft = errors.New("the caller left before the secret was read")

// secretReads runs Secret reads apart from the requests that ask for them, one at a
// time per ref. It authorizes nothing: ask it only for a ref whose caller has
// passed every check of handleScrapeAuth, joining a read included.
type secretReads struct {
	reader SecretReader
	// abandoned receives the outcome of a read all of whose callers had left.
	abandoned func(ref secretRef, err error)
	// life ends with stop, and every read with it.
	life context.Context
	stop context.CancelFunc

	mu       sync.Mutex
	inFlight map[secretRef]*secretRead
}

type secretRef struct{ namespace, name, key string }

// secretRead is one read. value and err are set before done is closed.
type secretRead struct {
	done  chan struct{}
	value string
	err   error
	// waiting counts the callers still there, under secretReads.mu.
	waiting int
}

func newSecretReads(reader SecretReader, abandoned func(ref secretRef, err error)) *secretReads {
	life, stop := context.WithCancel(context.Background())
	return &secretReads{
		reader: reader, abandoned: abandoned,
		life: life, stop: stop,
		inFlight: map[secretRef]*secretRead{},
	}
}

// get returns the ref's value, errCallerLeft if ctx ends first, or errDraining after
// stop.
func (s *secretReads) get(ctx context.Context, ref secretRef) (string, error) {
	if s.life.Err() != nil {
		return "", errDraining
	}
	s.mu.Lock()
	read, ok := s.inFlight[ref]
	if !ok {
		read = &secretRead{done: make(chan struct{})}
		s.inFlight[ref] = read
		go s.run(ref, read)
	}
	read.waiting++
	s.mu.Unlock()

	select {
	case <-read.done:
		return read.value, read.err
	case <-ctx.Done():
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	select {
	case <-read.done:
		// It finished counting on this caller to report the outcome.
		return read.value, read.err
	default:
		read.waiting--
		return "", errCallerLeft
	}
}

func (s *secretReads) run(ref secretRef, read *secretRead) {
	ctx, cancel := context.WithTimeout(s.life, secretReadTimeout)
	defer cancel()
	value, err := s.reader.Get(ctx, ref.namespace, ref.name, ref.key)
	if err != nil && s.life.Err() != nil {
		err = errDraining
	}
	s.mu.Lock()
	delete(s.inFlight, ref)
	read.value, read.err = value, err
	close(read.done)
	unheard := read.waiting == 0
	s.mu.Unlock()
	if unheard {
		s.abandoned(ref, err)
	}
}
