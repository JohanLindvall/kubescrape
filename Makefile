# SPDX-License-Identifier: MIT

BINARY  := kubescrape
IMAGE   ?= ghcr.io/johanlindvall/kubescrape
TAG     ?= latest
GOFLAGS := -trimpath

# Optional pipelines are behind POSITIVE build tags, and THIS variable is what
# makes the shipped binaries contain them: `make build`, `make test`, `make
# vet`, `make lint` and `make image` all pass -tags $(TAGS), so the default
# below reproduces exactly the binaries and image this repo has always built.
#
#   journald  the systemd journal reader. It is the SOLE reason the agent needs
#             cgo: it links libsystemd through coreos/go-systemd/sdjournal, and
#             the image carries libsystemd + six transitive .so files on
#             distroless/base for it. Drop the tag and the agent is CGO-free
#             and fully static (see Dockerfile.static / `make image-static`).
#   azure     the Azure diagnostics consumer (Event Hubs over Kafka). Eleven
#             franz-go packages, in every DaemonSet image, for a feature that
#             only ever runs in the one-replica singleton Deployment.
#   events    the Kubernetes events reader and its leader election, which are
#             the ONLY reason the agent links k8s.io/client-go — almost all of
#             its k8s.io/ + sigs.k8s.io/ dependency packages and MORE THAN HALF
#             the stripped agent binary (cmd/kubescrape-agent/buildtags.go
#             carries the dated measurement), on every node, for a pipeline
#             that (like azure) only ever runs in the one-replica singleton
#             Deployment.
#
#   make build                 # all three, i.e. today's binaries
#   make build TAGS=azure,events   # no journald: CGO_ENABLED=0, static agent
#   make build TAGS=journald,events # no franz-go
#   make build TAGS=journald,azure  # no client-go: the smallest DaemonSet agent
#   make build TAGS=           # none of them
#
# NOTE: a bare `go build ./cmd/kubescrape-agent/` passes no tags and therefore
# produces an agent with NONE of them. `make build` is the supported path.
# Such a binary still DEFINES -journald, -azure-diagnostics and -events (the
# manifests pass them and internal/manifestcheck guards that), but enabling one is a
# startup error naming the tag — and -check-config reports it too, along with
# an "optionalPipelines" field on the startup log line saying which binary you
# have.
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

# The linter analyzes the standard library of the INSTALLED Go, not go.mod's, so
# a toolchain upgrade can break lint on its own: v2.13.2 cannot decode Go
# 1.27.3's version-5 export data (its importer supports only version 4).
GOLANGCI_LINT_VERSION := v2.15.0
# Under hack/bin like helm, never GOPATH/bin: the pin is enforced by
# reinstalling, and a developer's own golangci-lint must not be the binary that
# gets replaced.
GOLANGCI_LINT         := hack/bin/golangci-lint

.PHONY: all build test quick race vet vulncheck fmt fmt-check tidy lint run image image-static dist verify-tags helm-lint check cluster-up cluster-down e2e chaos clean

all: build

# Everything a pre-merge check runs, ordered to fail fastest: formatting
# (reported, not rewritten — `make fmt` fixes), then static analysis, then the
# chart (helm-lint also bootstraps helm into hack/bin, which the chart golden
# tests in internal/chartcheck pick up), then the test suite and the build-tag
# guard.
#
# What one green `make check` covers, stated exactly, because it was documented
# as "the whole local CI story" while a whole file went uncompiled: the DEFAULT
# tag set is vetted, linted and TESTED, and EVERY variant's stubs are COMPILED
# (verify-tags, below). What CI adds on top is the tag-less variant's TEST run
# (`make build test TAGS=`), `make race` — the WHOLE tree under the race
# detector, default tags — `make vulncheck`, and a build of both images with
# each binary started inside its base. `make e2e` needs docker/kind and is
# deliberately separate from both.
check: fmt-check vet lint helm-lint test verify-tags

# Local build: unstripped, so delve/gdb work. The release IMAGE strips with
# -ldflags="-s -w" (see Dockerfile) for a ~30% smaller binary; that does not
# affect Go panic stack traces (the runtime reads pclntab, which -s/-w keep).
build:
	CGO_ENABLED=0 go build $(GOFLAGS) $(TAGFLAGS) -ldflags "$(LDFLAGS_VERSION)" -o bin/$(BINARY) ./cmd/kubescrape
	CGO_ENABLED=$(AGENT_CGO) go build $(GOFLAGS) $(TAGFLAGS) -ldflags "$(LDFLAGS_VERSION)" -o bin/$(BINARY)-agent ./cmd/kubescrape-agent

# The tags are passed here too, deliberately: without them the cmd tests would
# exercise the stub halves only, and every variant's tests would look green
# because the real code was never compiled. Test a variant the same way you
# build it (make test TAGS=azure).
test:
	go test $(TAGFLAGS) ./...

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

# The whole tree under the race detector, with the shipped tags. The WHOLE tree
# and not a hand-picked list: CI's list named six packages and skipped the ones
# whose lock discipline was most recently reworked into chunked, lock-releasing
# passes (cumagg, servicegraph, spanmetrics, tailbuffer) or lock-dropped reads
# (bearer), plus otlpexport, the tailer and the server — and their stall tests
# can only catch a data race when the detector is on. The allocation-budget and
# pool-identity tests skip themselves under -race (internal/testrace), so
# nothing has to be excluded by hand. cgo is required by the detector itself.
race:
	CGO_ENABLED=1 go test -race $(TAGFLAGS) ./...

vet:
	go vet $(TAGFLAGS) ./...

# The reachable-advisory scan behind go.mod's toolchain floor (AGENTS.md), over
# the TAGS set — the shipped pipelines' dependencies, not the stubs'. It needs
# the network (it fetches govulncheck and the vulnerability database), so it is
# a CI job and a pre-bump check rather than part of `make check`.
vulncheck:
	go run golang.org/x/vuln/cmd/govulncheck@latest $(TAGFLAGS) ./...

fmt:
	gofmt -w .

fmt-check:
	@out="$$(gofmt -l .)"; if [ -n "$$out" ]; then echo "needs gofmt (run make fmt):"; echo "$$out"; exit 1; fi

helm-lint:
	"$$(./hack/ensure-helm.sh)" lint charts/kubescrape

tidy:
	go mod tidy

# The version is checked on every run, not only when the binary is absent: a
# golangci-lint already in GOPATH/bin at another version silently ran a
# different rule set from CI's — passing locally on rules CI refuses, or the
# reverse — and the file target below can only see that the binary exists.
lint: $(GOLANGCI_LINT)
	@v="$$($(GOLANGCI_LINT) version --short 2>/dev/null || $(GOLANGCI_LINT) version 2>/dev/null)"; \
		case "$$v" in *$(patsubst v%,%,$(GOLANGCI_LINT_VERSION))*) ;; \
		*) echo "golangci-lint is $$v, the Makefile pins $(GOLANGCI_LINT_VERSION); reinstalling"; \
		   mkdir -p hack/bin && GOBIN="$(abspath hack/bin)" go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION) ;; esac
	$(GOLANGCI_LINT) run $(if $(strip $(TAGS)),--build-tags=$(TAGS),)

$(GOLANGCI_LINT):
	mkdir -p hack/bin && GOBIN="$(abspath hack/bin)" go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)

# The guard for the build tags: that the agent WITHOUT journald really is
# CGO-free (a stray import of internal/agent/journald would fail this build,
# not merely re-add a dependency) and that the agent WITHOUT azure really has
# dropped franz-go. Cheap enough for CI.
#
# The LAST command — the tag-less `go build ./cmd/kubescrape-agent` at the foot
# of the recipe — is not about linking at all: it is the only step of `make
# check` that TYPE-CHECKS two of the three stubs. (It was the third until the
# client-go guard was inserted above it; count from the bottom, not the top.)
# The first command, `-tags azure,events`, compiles journald_disabled.go (its
# `!journald` constraint holds) and nothing else of the three; the franz-go and
# client-go halves are `go list -deps`, which resolves imports WITHOUT
# type-checking; and fmt-check, vet, lint and test all run the DEFAULT tags,
# whose constraints exclude every stub. So azure_disabled.go (`//go:build
# !azure`) and events_disabled.go (`//go:build !events`) are compiled by no
# other step of `make check`: a broken edit to either passes the whole suite and
# fails only in CI's `make build test TAGS=`. The tag-less build compiles all
# three stubs (journald_disabled.go, azure_disabled.go, events_disabled.go),
# needs no cgo and no libsystemd, and costs a few seconds. Do not "simplify" it
# away as redundant with the -tags azure,events build above: they cover
# different files.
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
# with journald the default Dockerfile (cgo agent, distroless/base plus
# libsystemd and its .so files), without it Dockerfile.static — a TAGS without
# journald used to build the cgo-free agent onto distroless/base anyway,
# shipping libsystemd for nothing. The TAG is NOT suffixed here: hack/e2e.sh
# runs `make image IMAGE=… TAG=…` and then loads exactly $IMAGE:$TAG, so a
# `make e2e TAGS=azure,events` (TAGS reaches this sub-make through the
# environment) must produce that name or e2e silently tests a stale image.
# Each Dockerfile still decides the same thing for itself, because a direct
# `docker build` never sees this variable.
image:
	docker build -f $(if $(filter 1,$(AGENT_CGO)),Dockerfile,Dockerfile.static) --build-arg TAGS=$(TAGS) --build-arg VERSION=$(VERSION) -t $(IMAGE):$(TAG) .

# Static variant: no journald, hence no cgo, hence no libsystemd — so both
# binaries fit distroless/static instead of distroless/base + seven .so files.
# The Azure consumer is kept (it is cgo-free); pass TAGS_STATIC= to drop it too.
# It is `image` with TAGS_STATIC and a `-static` tag suffix, so `make image
# image-static` builds both without the two names colliding.
#
# TAGS_STATIC, not TAGS: this target deliberately does not read TAGS, because
# TAGS defaults to journald,azure,events and journald is the whole reason the
# static image cannot exist. The comment used to say `TAGS=`, which silently did
# nothing and left franz-go in the image the operator was trying to slim.
#
# A TAGS_STATIC carrying journald is REFUSED here, before delegating: `image`
# follows journald to the cgo Dockerfile, so it would build the distroless/base
# image and tag it `-static`, and Dockerfile.static's own refusal would never
# run. (No commas in the message: they would split the $(if) arguments.)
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
# blackholed — and asserts the invariant that must survive it. They take
# minutes each (real outages, real recovery), so they are NOT part of `make
# check`; run one at a time with hack/chaos/<name>.sh, or all of them here.
chaos:
	@for s in hack/chaos/collector-outage.sh hack/chaos/agent-kill.sh \
	          hack/chaos/log-rotation.sh hack/chaos/apiserver-blackhole.sh; do \
	  echo; echo "=== $$s ==="; "$$s" || exit 1; \
	done
	@echo; echo "all chaos scenarios PASSED"

clean:
	rm -rf bin dist
