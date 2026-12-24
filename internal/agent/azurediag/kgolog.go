// SPDX-License-Identifier: MIT

package azurediag

// franz-go's own logging, routed through slog. kgo retries connection, TLS and SASL
// failures internally, so without a logger a blocked port or an unresolvable host is
// silent.
//
// Its Error and Warn become Warn, because kgo's retry handles them; its Info and Debug
// become Debug, because Info must stay quiet in steady state.
//
// kgo does not log SASL credentials (checked at franz-go v1.22.5). This adapter must not
// widen that: forward the fields verbatim and never build one from a credential.

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/JohanLindvall/kubescrape/internal/logdedupe"
	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// kgo warns once per connection attempt, so its warnings are throttled, keyed by message: a
// looping dial failure must not suppress the SASL failure that explains it. A message about
// one partition is keyed by that too, so that one reset does not hide another.
const (
	kgoWarnWindow = time.Minute
	// kgo has on the order of a hundred distinct log strings, and few of them
	// name a partition.
	kgoWarnKeys = 256
)

// kgoLogger adapts kgo.Logger onto a slog.Logger.
type kgoLogger struct {
	log *slog.Logger
	// warns is per adapter, so that one client's trouble does not silence another's.
	warns *logdedupe.Table
}

// Level is asked per record; kgo formats nothing below it.
func (k kgoLogger) Level() kgo.LogLevel {
	if k.log.Enabled(context.Background(), slog.LevelDebug) {
		return kgo.LogLevelDebug
	}
	return kgo.LogLevelInfo // for firstFetchReset
}

// firstFetchReset starts the only report of a position that the client reset
// before it consumed anything. The client logs it at Info and tells the poll
// nothing. TestEachResetBeforeTheFirstRecordIsReported notices a changed text.
const firstFetchReset = "received OFFSET_OUT_OF_RANGE on the first fetch"

func (k kgoLogger) Log(level kgo.LogLevel, msg string, keyvals ...any) {
	lvl := slog.LevelDebug
	if strings.HasPrefix(msg, firstFetchReset) {
		// Not throttled: each one is a reset of its own.
		obs.AzureOffsetResets.Inc()
		k.log.Warn("event hubs offset is not in the log: it expired, or the hub was truncated or recreated; the position was reset "+
			"to the oldest retained record, so a gap or duplicates are possible", keyvals...)
		return
	}
	if level == kgo.LogLevelError || level == kgo.LogLevelWarn {
		lvl = slog.LevelWarn
		allow, saturated := k.warns.Allow(warnKey(msg, keyvals))
		if saturated {
			// Logged once: what follows is truncated.
			k.log.Warn("event hubs client: too many distinct client warnings; further NEW ones are suppressed",
				"keys", kgoWarnKeys, "interval", kgoWarnWindow)
		}
		if !allow {
			return
		}
	}
	// Debug is not throttled: it is read during an incident, where a gap is worse than
	// volume. kgoLevel tells kgo's Error and Warn apart, which are both Warn here.
	args := append([]any{"kgoLevel", level.String()}, keyvals...)
	k.log.Log(context.Background(), lvl, "event hubs client: "+msg, args...)
}

// warnKey is the throttle key of one kgo record: its message, and the topic and
// partition when it names them.
func warnKey(msg string, keyvals []any) string {
	for i := 0; i+1 < len(keyvals); i += 2 {
		if key := keyvals[i]; key == "topic" || key == "partition" {
			msg += fmt.Sprintf("/%v", keyvals[i+1])
		}
	}
	return msg
}

func kgoLoggerFor(log *slog.Logger) kgo.Logger {
	if log == nil {
		log = slog.Default()
	}
	return kgoLogger{log: log, warns: logdedupe.New(kgoWarnKeys, kgoWarnWindow)}
}

// describeMechanism returns the mechanism's name, which is all that may be logged about a
// credential.
func describeMechanism(cfg *KafkaConfig) string {
	if cfg.Mechanism == nil {
		return "none"
	}
	return cfg.Mechanism.Name()
}
