# SPDX-License-Identifier: MIT

BINARY  := kubescrape
IMAGE   ?= ghcr.io/johanlindvall/kubescrape
TAG     ?= latest
GOFLAGS := -trimpath

# Optional pipelines are behind POSITIVE build tags. This default is what the
# shipped binaries and image contain, and every build, test, vet and lint target
# passes it.
#
#   journald  the systemd journal reader: the SOLE reason the agent needs cgo
#             and the image carries libsystemd. Without it the agent is static
#             (Dockerfile.static / `make image-static`).
#   azure     the Azure diagnostics consumer; links franz-go.
#   events    the Kubernetes events reader and its leader election: the only
#             reason the agent links client-go, more than half the stripped
#             binary.
#
#   make build TAGS=azure,events    # no journald: CGO_ENABLED=0, static agent
#   make build TAGS=                # none of them
#
# A bare `go build ./cmd/kubescrape-agent/` passes no tags and has NONE of them.
# It still defines their flags, but enabling one is a startup (and
# -check-config) error naming the tag.
TAGS     ?= journald,azure,events
TAGFLAGS := $(if $(strip $(TAGS)),-tags $(TAGS),)
# What `make image-static` builds: everything except journald, which is what
# makes both binaries static (see Dockerfile.static).
TAGS_STATIC ?= azure,events
# The agent needs cgo only for journald; without that tag it builds static.
AGENT_CGO := $(if $(findstring journald,$(TAGS)),1,0)

# The version both binaries report (internal/obs.Version: the startup line's
# version= and the service.version resource attribute), stamped at link time by
# `build`, `image` and `dist`. A release passes its tag (VERSION=v1.2.3); unset,
# it is `git describe`: the nearest tag plus the commits since, or the bare
# commit before the first tag. The image build cannot derive it for itself:
# .dockerignore keeps .git out of the build context.
ifeq ($(origin VERSION),undefined)
VERSION := $(shell git describe --tags --always --dirty 2>/dev/null)
endif
LDFLAGS_VERSION := -X github.com/JohanLindvall/kubescrape/internal/obs.Version=$(VERSION)

# The linter analyzes the standard library of the INSTALLED Go, so a toolchain
# upgrade can break lint on its own and need a newer version here.
GOLANGCI_LINT_VERSION := v2.15.0
# Under hack/bin like helm, never GOPATH/bin: the pin is enforced by
# reinstalling, and a developer's own golangci-lint must not be the binary that
# gets replaced.
GOLANGCI_LINT         := hack/bin/golangci-lint

.PHONY: all build test quick race flake bench-compare vet vulncheck fmt fmt-check tidy lint lint-variants run image image-static dist verify-tags helm-lint check check-all cluster-up cluster-down e2e chaos clean

all: build

# The local pre-merge check, ordered to fail fastest. helm-lint also bootstraps
# the helm the chart golden tests need, so it comes before test.
#
# It tests the DEFAULT tag set and compiles every variant's stubs. CI adds the
# tag-less test run, `make race` and both images; `make e2e` needs docker/kind
# and is separate from both.
check: fmt-check vet lint helm-lint test verify-tags

# `check` plus the race, tag-less, lint-variant and vulnerability runs, in parallel; the slow
# half starts only once the fast half passes. It needs the network (vulncheck).
check-all:
	@./hack/check-all.sh

# Local build: unstripped, so delve/gdb work. The release IMAGE strips with
# -ldflags="-s -w" (see Dockerfile) for a ~30% smaller binary; that does not
# affect Go panic stack traces (the runtime reads pclntab, which -s/-w keep).
build:
	CGO_ENABLED=0 go build $(GOFLAGS) $(TAGFLAGS) -ldflags "$(LDFLAGS_VERSION)" -o bin/$(BINARY) ./cmd/kubescrape
	CGO_ENABLED=$(AGENT_CGO) go build $(GOFLAGS) $(TAGFLAGS) -ldflags "$(LDFLAGS_VERSION)" -o bin/$(BINARY)-agent ./cmd/kubescrape-agent

# Tagged like the build: without the tags the cmd tests exercise only the stubs.
# Test a variant the way you build it (make test TAGS=azure). TESTFLAGS adds go
# test flags, here and to race.
TESTFLAGS ?=
test:
	go test $(TAGFLAGS) $(TESTFLAGS) ./...

# The inner loop: vet, then test, the packages under change and nothing else.
# Passing tests here log real warnings, which bury a failure, so the log records
# are filtered out of what is printed; the unfiltered log is kept on a failure.
# `make check` remains the pre-merge check.
quick:
	@test -n "$(PKG)" || { echo "usage: make quick PKG=./internal/scrape/..."; exit 2; }
	go vet $(TAGFLAGS) $(PKG)
	@log=$$(mktemp -t kubescrape-quick.XXXXXX); \
		if go test $(TAGFLAGS) $(PKG) >$$log 2>&1; then rc=0; else rc=1; fi; \
		grep -vE '^time=|^[0-9]{4}/[0-9]{2}/[0-9]{2} |\[no test files\]' $$log; \
		if [ $$rc -eq 0 ]; then rm -f $$log; else echo "full log: $$log"; fi; exit $$rc

# The race detector with the shipped tags, over the WHOLE tree unless PKG names
# packages: a fixed list would silently miss newly reworked locking. Allocation
# and pool-identity tests skip themselves under -race (internal/testrace). The
# detector needs cgo.
race:
	CGO_ENABLED=1 go test -race $(TAGFLAGS) $(TESTFLAGS) $(or $(strip $(PKG)),./...)

# Hunts flaky tests: the packages' tests, compiled once and run repeatedly in
# parallel processes for FLAKE_SECONDS per package. RUN picks tests by regexp,
# RACE=1 adds the race detector.
FLAKE_SECONDS ?= 60
flake:
	@test -n "$(PKG)" || { echo "usage: make flake PKG=./internal/store [RUN=TestName] [RACE=1] [FLAKE_SECONDS=60]"; exit 2; }
	@FLAKE_SECONDS=$(FLAKE_SECONDS) ./hack/flake.sh '$(value RUN)' $(if $(filter 1,$(RACE)),-race) $(TAGFLAGS) -- $(PKG)

# Compares the benchmarks in PKG matching BENCH between the BASE ref and the
# working tree, alternating between the two so machine drift hits both alike.
# $(value) keeps a `$` in the regexp, which make would otherwise expand.
BENCHSTAT_VERSION := v0.0.0-20261209194708-331cfee220ce
BENCHSTAT         := hack/bin/benchstat
BASE   ?= main
BENCH  ?= .
ROUNDS ?= 10
bench-compare:
	@test -n "$(PKG)" || { echo "usage: make bench-compare PKG=./internal/store [BASE=main] [BENCH=regexp] [ROUNDS=10]"; exit 2; }
	@go version -m $(BENCHSTAT) 2>/dev/null | grep -qF $(BENCHSTAT_VERSION) || \
		{ mkdir -p hack/bin && GOBIN="$(abspath hack/bin)" go install golang.org/x/perf/cmd/benchstat@$(BENCHSTAT_VERSION); }
	@ROUNDS=$(ROUNDS) ./hack/bench-compare.sh '$(BASE)' '$(value BENCH)' $(TAGFLAGS) -- $(PKG)

vet:
	go vet $(TAGFLAGS) ./...

# The reachable-advisory scan behind go.mod's toolchain floor (its `go` line), over
# the TAGS set — the shipped pipelines' dependencies, not the stubs'. It needs
# the network (it fetches govulncheck and the vulnerability database), so it is
# a daily workflow and a pre-bump check rather than part of `make check`.
vulncheck:
	./hack/vulncheck.sh $(TAGFLAGS)

fmt:
	gofmt -w .

fmt-check:
	@out="$$(gofmt -l .)"; if [ -n "$$out" ]; then echo "needs gofmt (run make fmt):"; echo "$$out"; exit 1; fi

helm-lint:
	"$$(./hack/ensure-helm.sh)" lint charts/kubescrape

tidy:
	go mod tidy

# The version is checked on every run, not only when the binary is absent: an
# older binary would run a different rule set from CI's. Runs share one lock per
# machine: --allow-serial-runners waits for it, where the default fails.
lint: $(GOLANGCI_LINT)
	@v="$$($(GOLANGCI_LINT) version --short 2>/dev/null || $(GOLANGCI_LINT) version 2>/dev/null)"; \
		case "$$v" in *$(patsubst v%,%,$(GOLANGCI_LINT_VERSION))*) ;; \
		*) echo "golangci-lint is $$v, the Makefile pins $(GOLANGCI_LINT_VERSION); reinstalling"; \
		   mkdir -p hack/bin && GOBIN="$(abspath hack/bin)" go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION) ;; esac
	$(GOLANGCI_LINT) run --allow-serial-runners $(if $(strip $(TAGS)),--build-tags=$(TAGS),)

# Code that one build tag's files use is unused without that tag, and `lint` sees
# only the default set. These are the other combinations of the three tags.
lint-variants:
	@for tags in "" journald azure events journald,azure journald,events azure,events; do \
		echo "lint with TAGS=$$tags"; \
		$(MAKE) --no-print-directory lint TAGS="$$tags" || exit 1; \
	done

$(GOLANGCI_LINT):
	mkdir -p hack/bin && GOBIN="$(abspath hack/bin)" go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)

# The guard for the build tags: no cgo without journald, no franz-go without
# azure, no client-go without events.
#
# Keep the LAST command, the tag-less build: it is the only step of `make check`
# that type-checks azure_disabled.go and events_disabled.go. `go list -deps`
# does not type-check, and the first build covers only journald_disabled.go.
verify-tags:
	CGO_ENABLED=0 go build $(GOFLAGS) -tags azure,events -o /dev/null ./cmd/kubescrape-agent
	@n=$$(go list -deps -tags journald,events ./cmd/kubescrape-agent | grep -c franz-go || true); \
		test "$$n" -eq 0 || { echo "franz-go still linked without the azure tag ($$n packages)"; exit 1; }
	@n=$$(go list -deps -tags journald,azure ./cmd/kubescrape-agent | grep -cE '^(k8s\.io/client-go|k8s\.io/api/)' || true); \
		test "$$n" -eq 0 || { echo "k8s.io/client-go still linked without the events tag ($$n packages) — half the agent binary is riding on one import"; exit 1; }
	CGO_ENABLED=0 go build $(GOFLAGS) -o /dev/null ./cmd/kubescrape-agent
	@echo "build tags verified: no cgo without journald, no franz-go without azure, no client-go without events, every stub compiles"

run: build
	./bin/$(BINARY)

# The Dockerfile follows TAGS the way `build`'s CGO_ENABLED does (AGENT_CGO):
# with journald the cgo Dockerfile, without it Dockerfile.static. The TAG is not
# suffixed: hack/e2e.sh loads exactly $IMAGE:$TAG, so another name would make
# e2e test a stale image.
image:
	docker build -f $(if $(filter 1,$(AGENT_CGO)),Dockerfile,Dockerfile.static) --build-arg TAGS=$(TAGS) --build-arg VERSION=$(VERSION) -t $(IMAGE):$(TAG) .

# Static variant: `image` with TAGS_STATIC and a `-static` tag suffix. It does not
# read TAGS, whose default carries journald, which the static base cannot run. A
# TAGS_STATIC carrying journald is refused here, since `image` would build the cgo
# Dockerfile and tag it `-static`. (No commas in the message: they would split the
# $(if) arguments.)
image-static:
	$(if $(findstring journald,$(TAGS_STATIC)),$(error image-static cannot carry journald (TAGS_STATIC=$(TAGS_STATIC)): it needs cgo and libsystemd; build that image with make image))
	$(MAKE) image TAGS=$(TAGS_STATIC) TAG=$(TAG)-static

# The release assets, into dist/: what .github/workflows/release.yml attaches
# to a GitHub release, buildable here to inspect exactly that. VERSION must be
# the release tag, vMAJOR.MINOR.PATCH with an optional -prerelease: it is the
# image tag everything below pins, and a Helm chart version must be SemVer,
# which `git describe` output is not.
#
#   - the Helm chart, packaged as version MAJOR.MINOR.PATCH with appVersion
#     VERSION, so its default image is $(IMAGE):VERSION rather than the
#     floating `latest` that main's chart defaults to;
#   - deploy/*.yaml with the image pinned the same way;
#   - per DIST_ARCHES, a tarball of both binaries in the TAGS_STATIC variant
#     (no journald, so no cgo: they run on any Linux), stripped like the images;
#   - SHA256SUMS over all of them.
DIST_ARCHES ?= amd64 arm64
dist:
	$(if $(shell printf '%s' '$(VERSION)' | grep -Ex 'v[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?'),,$(error dist needs VERSION=vMAJOR.MINOR.PATCH (the release tag) but got "$(VERSION)"))
	rm -rf dist && mkdir dist
	"$$(./hack/ensure-helm.sh)" package charts/kubescrape --version $(patsubst v%,%,$(VERSION)) --app-version $(VERSION) --destination dist
	set -e; for f in deploy/*.yaml; do \
		out="dist/$$(basename "$$f")"; \
		sed 's#$(IMAGE):latest#$(IMAGE):$(VERSION)#' "$$f" > "$$out"; \
		if ! grep -q 'image: $(IMAGE):$(VERSION)$$' "$$out" || grep -q 'kubescrape:latest' "$$out"; then \
			echo "$$out: the image is not pinned to $(IMAGE):$(VERSION)" >&2; exit 1; \
		fi; \
	done
	set -e; for arch in $(DIST_ARCHES); do \
		d="dist/$(BINARY)_$(VERSION)_linux_$$arch"; mkdir "$$d"; \
		for cmd in $(BINARY) $(BINARY)-agent; do \
			CGO_ENABLED=0 GOOS=linux GOARCH=$$arch go build $(GOFLAGS) -tags "$(TAGS_STATIC)" \
				-ldflags "-s -w $(LDFLAGS_VERSION)" -o "$$d/$$cmd" "./cmd/$$cmd"; \
		done; \
		cp LICENSE "$$d/"; \
		tar -C dist -czf "$$d.tar.gz" "$$(basename "$$d")"; \
		rm -r "$$d"; \
	done
	cd dist && sha256sum -- * > SHA256SUMS

# Three-node kind test cluster (see hack/).
cluster-up:
	./hack/cluster-up.sh

cluster-down:
	./hack/cluster-down.sh

# End-to-end smoke test: build the image, load it into the kind cluster
# (created if absent), deploy the shipped deploy/kubernetes.yaml and
# deploy/agent.yaml (not events.yaml or servicegraph.yaml) plus the debug
# collector,
# and assert the pipeline works — readiness gates clear, targets are
# discovered, the store answers, telemetry reaches the collector, and the
# protobuf scrape path converts a real native histogram (hack/nhexporter). The
# cluster is left running for iteration; KEEP=0 tears it down afterwards.
e2e:
	./hack/e2e.sh

# Chaos scenarios against the deployment `make e2e` leaves running. Each one
# breaks something an operator's cluster will break on its own — the collector
# goes away, the agent is SIGKILLed, logs rotate under load, the API server is
# blackholed, the events singleton restarts — and asserts the invariant that must survive it. They take
# minutes each (real outages, real recovery), so they are NOT part of `make
# check`; run one at a time with hack/chaos/<name>.sh, or all of them here.
chaos:
	@for s in hack/chaos/collector-outage.sh hack/chaos/agent-kill.sh \
	          hack/chaos/log-rotation.sh hack/chaos/apiserver-blackhole.sh \
	          hack/chaos/events-restart.sh; do \
	  echo; echo "=== $$s ==="; "$$s" || exit 1; \
	done
	@echo; echo "all chaos scenarios PASSED"

clean:
	rm -rf bin dist
