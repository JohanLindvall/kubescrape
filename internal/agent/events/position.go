// SPDX-License-Identifier: MIT

package events

// The position is stored in a ConfigMap and not in a node-local file, because the leader
// moves between nodes.
//
// A stored position is only ever a lower bound on what was delivered: every writer advances
// it solely past acknowledged events. Two concurrent writers therefore need no fencing: a
// stale write replays events and never loses any.

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// positionKey holds the whole JSON document, so that a write is one atomic update.
const positionKey = "position"

type Position struct {
	// ResourceVersion resumes the watch exactly, until it leaves the API server's watch
	// window after some minutes.
	ResourceVersion string `json:"resourceVersion"`
	// Watermark is the time of the newest exported event, which filters a relist.
	Watermark time.Time `json:"watermark"`
	// Holder and Updated are diagnostics. Updated is not a heartbeat: Reader.persist does
	// not rewrite an unchanged position.
	Holder  string    `json:"holder,omitempty"`
	Updated time.Time `json:"updated"`
}

// PositionStore persists the resume point somewhere every replica can read.
type PositionStore interface {
	Load(ctx context.Context) (pos Position, found bool, err error)
	Save(ctx context.Context, pos Position) error
}

type ConfigMapStore struct {
	Client    kubernetes.Interface
	Namespace string
	Name      string

	// cached is the last object read or written, for optimistic concurrency.
	cached *corev1.ConfigMap
}

// Load reads the stored position. A missing ConfigMap is a cold start. One that cannot be
// read or parsed is an error, so that it does not pass for a first run
// (Reader.loadPosition).
func (s *ConfigMapStore) Load(ctx context.Context) (Position, bool, error) {
	cm, err := s.Client.CoreV1().ConfigMaps(s.Namespace).Get(ctx, s.Name, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return Position{}, false, nil
		}
		return Position{}, false, err
	}
	s.cached = cm
	raw, ok := cm.Data[positionKey]
	if !ok || raw == "" {
		return Position{}, false, nil
	}
	var pos Position
	if err := json.Unmarshal([]byte(raw), &pos); err != nil {
		return Position{}, false, fmt.Errorf("decoding %s/%s: %w", s.Namespace, s.Name, err)
	}
	if pos.ResourceVersion == "" {
		return Position{}, false, nil
	}
	return pos, true, nil
}

// Save writes the position, creating the ConfigMap on first use. It retries one conflict:
// the other writer is a replica that has not noticed losing the lease, and either value is
// safe.
func (s *ConfigMapStore) Save(ctx context.Context, pos Position) error {
	pos.Updated = time.Now().UTC()
	body, err := json.Marshal(pos)
	if err != nil {
		return err
	}
	for range 2 {
		cm := s.cached
		if cm == nil {
			cm, err = s.Client.CoreV1().ConfigMaps(s.Namespace).Get(ctx, s.Name, metav1.GetOptions{})
			if apierrors.IsNotFound(err) {
				created, cerr := s.Client.CoreV1().ConfigMaps(s.Namespace).Create(ctx, &corev1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{Name: s.Name, Namespace: s.Namespace},
					Data:       map[string]string{positionKey: string(body)},
				}, metav1.CreateOptions{})
				if cerr == nil {
					s.cached = created
					return nil
				}
				if !apierrors.IsAlreadyExists(cerr) {
					return cerr
				}
				s.cached = nil
				continue // someone created it first; re-read and update
			}
			if err != nil {
				return err
			}
		}
		next := cm.DeepCopy()
		if next.Data == nil {
			next.Data = map[string]string{}
		}
		next.Data[positionKey] = string(body)
		updated, uerr := s.Client.CoreV1().ConfigMaps(s.Namespace).Update(ctx, next, metav1.UpdateOptions{})
		if uerr == nil {
			s.cached = updated
			return nil
		}
		if !apierrors.IsConflict(uerr) && !apierrors.IsNotFound(uerr) {
			return uerr
		}
		s.cached = nil // re-read on the retry
		err = uerr
	}
	return err
}

// Op labels for obs.EventPositionErrors.
const (
	opLoad = "load"
	opSave = "save"
)

// loadPosition reads the stored resume point and applies the start policy.
func (r *Reader) loadPosition(ctx context.Context) {
	if r.cfg.Positions == nil {
		return
	}
	pos, found, err := r.cfg.Positions.Load(ctx)
	switch {
	case err != nil:
		// An unreadable position is not a first run. The cold-start policy of `auto` takes
		// the current revision, so one failed Get would lose every event since the
		// predecessor stopped. Replay the backlog instead, unfiltered, which costs
		// duplicates. An explicit `end` or `start` is honoured.
		//
		// OR-ed, never assigned: one Reader serves every leadership term, and a relist
		// armed in an earlier one must not be disarmed.
		obs.EventPositionErrors.WithLabelValues(opLoad).Inc()
		r.relist = r.relist || r.cfg.StartMode == StartAuto
		r.log.Warn("event position unreadable", "error", err,
			"startMode", r.cfg.StartMode, "replayingBacklog", r.relist)
	case found:
		r.committed = pos
		r.log.Info("resuming events", "resourceVersion", pos.ResourceVersion, "watermark", pos.Watermark)
	}
}

// persist writes the position, at most every PersistInterval unless forced (shutdown). An
// unchanged position is not written again, because every write is a new etcd revision. The
// first write of a leadership term is always made, so that Holder names the leader.
func (r *Reader) persist(ctx context.Context, force bool) {
	if r.cfg.Positions == nil || r.committed.ResourceVersion == "" {
		return
	}
	now := r.now()
	if !force && now.Sub(r.lastPersist) < r.cfg.PersistInterval {
		return
	}
	if !force && r.savedThisTerm && r.lastSaved.ResourceVersion == r.committed.ResourceVersion &&
		r.lastSaved.Watermark.Equal(r.committed.Watermark) {
		return
	}
	r.lastPersist = now
	pos := r.committed
	pos.Holder = hostname()
	if err := r.cfg.Positions.Save(ctx, pos); err != nil {
		obs.EventPositionErrors.WithLabelValues(opSave).Inc()
		if _, loud := r.persistOutage.Fail(now, positionWarnEvery); loud {
			r.log.Warn("writing the event position failed; a restart or leader handover will resume from the last position that was written, replaying what has happened since",
				"error", err, "eventsPositionConfigmap", r.positionRef(), "resourceVersion", pos.ResourceVersion)
		}
		return
	}
	r.lastSaved, r.savedThisTerm = r.committed, true
	if failures, lasted, ok := r.persistOutage.Recover(now); ok {
		r.log.Info("writing the event position recovered", "resourceVersion", pos.ResourceVersion,
			"failures", failures, "outage", lasted)
	}
	r.log.Debug("event position written", "resourceVersion", pos.ResourceVersion,
		"watermark", pos.Watermark, "forced", force)
}

const positionWarnEvery = 5 * time.Minute

// positionRef names the ConfigMap for a log line, or returns "" for another store.
func (r *Reader) positionRef() string {
	if s, ok := r.cfg.Positions.(*ConfigMapStore); ok {
		return s.Namespace + "/" + s.Name
	}
	return ""
}

func hostname() string {
	h, _ := osHostname()
	return h
}

// osHostname is a variable so tests can pin the holder field.
var osHostname = func() (string, error) {
	return os.Hostname()
}
