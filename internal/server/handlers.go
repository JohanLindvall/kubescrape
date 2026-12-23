// SPDX-License-Identifier: MIT

package server

// The lookup handlers for the v1 metadata endpoints (containers, pods, node
// metadata), the shared JSON response helpers and the wait budget.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/store"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// handleContainer serves GET /v1/containers/{id}?wait=2s. The ID may include the
// runtime prefix ("containerd://..."), URL-escaped or not. An unknown ID blocks
// up to the wait budget, covering the gap between container start and the API
// server reporting the ID.
func (s *Server) handleContainer(w http.ResponseWriter, r *http.Request) {
	wait, err := s.waitBudget(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	id := kubemeta.NormalizeContainerID(r.PathValue("id"))
	if id == "" {
		writeError(w, http.StatusBadRequest, "empty container id")
		return
	}
	if len(id) > kubemeta.MaxContainerIDLen {
		// Hostile input, not a container that may yet appear: it must not reach the
		// store's waiter map.
		writeError(w, http.StatusBadRequest, "container id too long")
		return
	}
	// NormalizeContainerID returns a slice of the path. The id is held for the
	// whole wait and as the store's waiter key, so without a copy it would pin the
	// whole (up to ~16 KB) path.
	id = strings.Clone(id)

	// Must run before either parking spot below, and after everything needed from
	// the head has been read.
	releaseParkedHead(r, "id")

	ctx, cancel := context.WithTimeout(r.Context(), wait)
	defer cancel()

	// Every agent polls this route for every log file, so Debug lines report only
	// lookups that blocked or were refused. slog evaluates arguments eagerly, so
	// even time.Now is behind the level check.
	debug := s.log().Enabled(ctx, slog.LevelDebug)
	var started time.Time
	if debug {
		started = time.Now()
	}

	// A cache that has not finished its initial sync must not answer "not found",
	// so spend the wait budget on readiness first.
	if err := s.waitReady(ctx); err != nil {
		// Another replica can answer a drained or shed lookup at once;
		// errNotSynced only means this one is still filling its caches.
		if errors.Is(err, errDraining) || errors.Is(err, store.ErrTooManyWaiters) {
			w.Header().Set("Retry-After", "1")
		}
		writeError(w, http.StatusServiceUnavailable, err.Error())
		return
	}

	res, ok, err := s.store.GetContainer(ctx, id)
	if err != nil {
		// The store refused to wait: the waiter cap is full (ErrTooManyWaiters) or
		// it is shutting down (ErrShuttingDown). Retryable, never a 404: the
		// container may exist.
		if debug {
			s.log().Debug("container lookup refused before it could wait",
				"id", id, "wait", wait, "error", err)
		}
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	if debug {
		// The store does not report whether a lookup parked, so elapsed time is
		// what tells it from a warm hit.
		if waited := time.Since(started); waited >= blockedLookupFloor {
			s.log().Debug("container lookup blocked and then woke",
				"id", id, "elapsed", waited.Round(time.Millisecond), "wait", wait, "found", ok)
		}
	}
	if !ok {
		// Tell a lookup that blocked for its whole budget from an instant miss:
		// both are a 404. A client hanging up cancels instead, and a ?wait=0
		// context is already expired on arrival.
		if wait > 0 && errors.Is(ctx.Err(), context.DeadlineExceeded) {
			obs.ContainerLookupTimeouts.Inc()
			// Keyless: container ids churn, so a keyed table would fill with keys
			// that never repeat.
			if s.warnLookupTimeout.Allow(lookupTimeoutWarnEvery) {
				s.log().Warn("container lookup timed out: the id never appeared in the store within the wait budget",
					"id", id, "wait", wait,
					"note", "the agent retries, and the log lines of that container stay unattributed until it "+
						"resolves. A one-off is normal (the wait covers the gap between a container starting "+
						"and the kubelet posting its id, and a rotated file's id may never return); a sustained "+
						"rate means this replica's pod informer is not seeing those pods. Further reports are "+
						"suppressed for "+lookupTimeoutWarnEvery.String())
			}
		}
		writeError(w, http.StatusNotFound, fmt.Sprintf("container %q not found", id))
		return
	}
	s.enrich(&res.Pod, res.OwnerRefs)
	s.writeCached(w, r, kubemeta.ContainerMetadata{
		ContainerID: res.Container.ID,
		Container:   res.Container,
		Pod:         res.Pod,
	}, false)
}

// lookupTimeoutWarnEvery bounds the container-lookup timeout warning: a pod the
// informer cannot see stays unseen, and every agent retries for every file.
const lookupTimeoutWarnEvery = 5 * time.Minute

// blockedLookupFloor is the elapsed time above which a container lookup is
// reported at Debug as having blocked. A warm hit takes microseconds.
const blockedLookupFloor = time.Millisecond

// servePod is the shared body of the pod endpoints. notFound is evaluated
// lazily so the success path never formats it.
func (s *Server) servePod(w http.ResponseWriter, r *http.Request, policy cachePolicy, lookup func() (store.NodePod, bool), notFound func() string) {
	if !s.requireReady(w, "") {
		return
	}
	np, ok := lookup()
	if !ok {
		// Never cache a miss: it means "not attributable yet" (see noStore).
		if cc := policy.noStore(); cc != "" {
			w.Header().Set("Cache-Control", cc)
		}
		writeError(w, http.StatusNotFound, notFound())
		return
	}
	s.enrich(&np.Pod, np.OwnerRefs)
	if policy == cacheNone {
		w.Header().Set("Cache-Control", policy.noStore())
		s.writeJSON(w, http.StatusOK, np.Pod)
		return
	}
	s.writeCached(w, r, np.Pod, policy == cachePrivate)
}

// handlePod serves GET /v1/pods/{namespace}/{name}. Deleted pods stay resolvable
// until their tombstone expires.
func (s *Server) handlePod(w http.ResponseWriter, r *http.Request) {
	namespace, name := r.PathValue("namespace"), r.PathValue("name")
	s.servePod(w, r, cacheShared,
		func() (store.NodePod, bool) { return s.store.GetPodByName(namespace, name) },
		func() string { return fmt.Sprintf("pod %s/%s not found", namespace, name) })
}

// handlePodByUID serves GET /v1/pod-uids/{uid}. Deleted pods stay resolvable
// until their tombstone expires.
func (s *Server) handlePodByUID(w http.ResponseWriter, r *http.Request) {
	uid := r.PathValue("uid")
	s.servePod(w, r, cacheShared,
		func() (store.NodePod, bool) { return s.store.GetPodByUID(uid) },
		func() string { return fmt.Sprintf("pod uid %q not found", uid) })
}

// handlePodByIP serves GET /v1/pod-ips/{ip}: the live pod owning a pod IP.
// Deleted pods and hostNetwork pods never resolve.
func (s *Server) handlePodByIP(w http.ResponseWriter, r *http.Request) {
	ip := r.PathValue("ip")
	s.servePod(w, r, cacheNone, // see cacheNone: recycled IPs need immediacy
		func() (store.NodePod, bool) { return s.store.GetPodByIP(ip) },
		func() string { return fmt.Sprintf("no live pod with IP %q", ip) })
}

// handleNodeMetadata serves GET /v1/nodes/{node}/metadata: the node's labels and
// annotations.
func (s *Server) handleNodeMetadata(w http.ResponseWriter, r *http.Request) {
	if !s.requireReady(w, "") {
		return
	}
	node := r.PathValue("node")
	meta := s.resolver.Node(node)
	if meta == nil {
		writeError(w, http.StatusNotFound, fmt.Sprintf("node %q not found", node))
		return
	}
	s.writeCached(w, r, kubemeta.NodeMetadata{Name: node, ObjectMeta: *meta}, false)
}

// waitBudget determines how long a container lookup may block: MaxWait by
// default, optionally shortened by ?wait= (a Go duration or plain seconds).
func (s *Server) waitBudget(r *http.Request) (time.Duration, error) {
	v := r.URL.Query().Get("wait")
	if v == "" {
		return s.maxWait, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		secs, ierr := strconv.Atoi(v)
		if ierr != nil {
			return 0, fmt.Errorf("invalid wait parameter %q: use a duration like 2s", v)
		}
		// Reject negatives before multiplying: a large one overflows and wraps
		// positive. Clamp as a duration below, not in whole seconds, which would
		// turn a sub-second maxWait into 0 for ?wait=1.
		if secs < 0 {
			return 0, errors.New("wait parameter must not be negative")
		}
		if secs > int(math.MaxInt64/int64(time.Second)) {
			d = s.maxWait
		} else {
			d = time.Duration(secs) * time.Second
		}
	}
	if d < 0 {
		return 0, errors.New("wait parameter must not be negative")
	}
	if d > s.maxWait {
		d = s.maxWait
	}
	return d, nil
}

// reportEncodeFailure reports a response this process could not serialise: a
// bug, since kubemeta documents hold nothing encoding/json refuses, and one that
// repeats on every request to the route. what names the response; outcome is one
// of the two constants below.
func (s *Server) reportEncodeFailure(what, outcome string, err error) {
	if s.warnEncode.Allow(encodeWarnEvery) {
		s.log().Error("encoding a response failed"+outcome,
			"what", what, "error", err,
			"note", "this cannot happen for a well-formed metadata document; further reports are suppressed for "+
				encodeWarnEvery.String())
	}
}

// What the client got: a response marshalled whole is answered 500, and a
// streamed one has already sent its status line.
const (
	encodeAnswered500 = ", so this route answers 500 until the offending object changes"
	encodeTruncated   = " after the status line was written, so the client received a truncated body"
)

const encodeWarnEvery = 5 * time.Minute

// writeJSON streams v as the JSON body of a status response.
func (s *Server) writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	// Any other error is almost always the client going away mid-write.
	if err := json.NewEncoder(w).Encode(v); err != nil && unencodable(err) {
		s.reportEncodeFailure("a streamed JSON response", encodeTruncated, err)
	}
}

// unencodable reports an error that names the value and not the connection.
func unencodable(err error) bool {
	var (
		unsupportedType  *json.UnsupportedTypeError
		unsupportedValue *json.UnsupportedValueError
		marshaler        *json.MarshalerError
	)
	return errors.As(err, &unsupportedType) || errors.As(err, &unsupportedValue) || errors.As(err, &marshaler)
}

// writeError answers status with {"error": msg}. A map[string]string is always
// encodable, so the only possible error is the client going away.
func writeError(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": msg})
}
