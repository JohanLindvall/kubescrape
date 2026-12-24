#!/usr/bin/env bash
# SPDX-License-Identifier: MIT

# CHAOS: restart the events singleton while Kubernetes events are being created:
# a graceful rollout, a SIGKILL, and a stop during which events keep coming.
#
# What must hold: the reader resumes from the position in its ConfigMap, so no
# event is skipped. A SIGKILL repeats what was exported since the position was
# last written (-events-position-interval), so duplicates are expected there.
#
# Deploys deploy/events.yaml for the run, and removes it again, unless the
# cluster already has it.
set -uo pipefail
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib.sh"
need_cluster

MARK="CHAOSEVENTS$(date +%s)"
DEPLOY=kubescrape-events
WORK=$(mktemp -d -t kubescrape-events.XXXXXX)
deployed=
replicas=1
proxy_pid=
writer_pid=

cleanup() {
  [ -z "$writer_pid" ] || kill "$writer_pid" 2>/dev/null
  [ -z "$proxy_pid" ] || kill "$proxy_pid" 2>/dev/null
  if [ -n "$deployed" ]; then
    "${KCTL[@]}" delete -f "$CHAOS_DIR/../../deploy/events.yaml" --ignore-not-found >/dev/null 2>&1
    # The reader creates these two itself.
    "${KCTL[@]}" -n "$NS" delete lease/kubescrape-cluster-leader configmap/kubescrape-events-position \
      --ignore-not-found >/dev/null 2>&1
  else
    "${KCTL[@]}" -n "$NS" scale "deploy/$DEPLOY" --replicas="$replicas" >/dev/null 2>&1
  fi
  rm -rf "$WORK"
}
trap cleanup EXIT

rolled_out() {
  "${KCTL[@]}" -n "$NS" rollout status "deploy/$DEPLOY" --timeout=180s >/dev/null || fail "$DEPLOY did not become available"
}
produced() { cat "$WORK/produced" 2>/dev/null || echo 0; }

if "${KCTL[@]}" -n "$NS" get "deploy/$DEPLOY" >/dev/null 2>&1; then
  replicas=$("${KCTL[@]}" -n "$NS" get "deploy/$DEPLOY" -o jsonpath='{.spec.replicas}')
else
  say "deploying the events singleton"
  deployed=1
  "${KCTL[@]}" apply -f "$CHAOS_DIR/../../deploy/events.yaml" >/dev/null || fail "could not apply deploy/events.yaml"
fi
rolled_out

"${KCTL[@]}" proxy --port=0 >"$WORK/proxy" 2>&1 &
proxy_pid=$!
for _ in $(seq 1 50); do
  API=$(sed -nE 's/^Starting to serve on (.*)$/\1/p' "$WORK/proxy")
  [ -n "$API" ] && break
  sleep 0.2
done
[ -n "${API:-}" ] || fail "kubectl proxy did not start: $(cat "$WORK/proxy")"

say "writer: numbered events, about 15/s"
echo run >"$WORK/state"
python3 - "$API" "$MARK" "$WORK" <<'PY' &
import datetime, json, sys, time, urllib.request
api, mark, work = sys.argv[1:]
n = 0
while (state := open(f"{work}/state").read().strip()) != "stop":
    if state != "run":  # also empty, while the shell rewrites the file
        time.sleep(0.1)
        continue
    now = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    event = {
        "metadata": {"generateName": "chaos-", "namespace": "default"},
        "involvedObject": {"kind": "Pod", "namespace": "default", "name": "chaos-events"},
        "reason": "ChaosSequence", "message": f"{mark} seq={n + 1}", "type": "Normal",
        "firstTimestamp": now, "lastTimestamp": now, "count": 1, "source": {"component": "chaos"},
    }
    request = urllib.request.Request(f"http://{api}/api/v1/namespaces/default/events",
                                     json.dumps(event).encode(), {"Content-Type": "application/json"})
    urllib.request.urlopen(request, timeout=10).close()
    n += 1
    with open(f"{work}/produced", "w") as f:
        f.write(str(n))
    time.sleep(0.05)
PY
writer_pid=$!
sleep 15

say "graceful rollout restart at event $(produced)"
"${KCTL[@]}" -n "$NS" rollout restart "deploy/$DEPLOY" >/dev/null || fail "could not restart $DEPLOY"
rolled_out
# Longer than -events-position-interval (10s), so that the kill finds a position
# written by the new process.
sleep 15

say "SIGKILL at event $(produced)"
POD=$("${KCTL[@]}" -n "$NS" get pods -l "app=$DEPLOY" -o jsonpath='{.items[0].metadata.name}')
crash_container "$POD" events
rolled_out
sleep 15

say "stopped while idle at event $(produced), then events created while it is down"
echo pause >"$WORK/state"
sleep 12
"${KCTL[@]}" -n "$NS" scale "deploy/$DEPLOY" --replicas=0 >/dev/null || fail "could not scale $DEPLOY down"
"${KCTL[@]}" -n "$NS" wait --for=delete pod -l "app=$DEPLOY" --timeout=120s >/dev/null || fail "$DEPLOY did not stop"
BEFORE=$(produced)
echo run >"$WORK/state"
sleep 10
[ "$(produced)" -gt "$BEFORE" ] || fail "no event was created while $DEPLOY was down"
"${KCTL[@]}" -n "$NS" scale "deploy/$DEPLOY" --replicas=1 >/dev/null || fail "could not scale $DEPLOY up"
rolled_out
sleep 10

echo stop >"$WORK/state"
wait "$writer_pid" || fail "the event writer failed after event $(produced)"
writer_pid=
say "letting the reader catch up"
sleep 20

say "verdict"
if gap_report "$MARK" "$(produced)"; then
  echo
  echo "CHAOS PASS: the events singleton skipped no event across a rollout, a SIGKILL and a stop"
else
  echo
  fail "the events singleton skipped events across a restart"
fi
