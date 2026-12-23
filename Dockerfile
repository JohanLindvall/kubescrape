# SPDX-License-Identifier: MIT

# Debian build stage: the agent links libsystemd (journald) via cgo, so it needs
# a glibc toolchain and the libsystemd headers (alpine/musl has no systemd).
# Move the Go minor together with go.mod's floor (the version CI installs), and
# keep the Debian suffix equal to the runtime's (bookworm =
# distroless/base-debian12): the agent's glibc linkage and the .so files staged
# below both come from this stage.
FROM golang:1.27.5-bookworm AS build
RUN apt-get update \
	&& apt-get install -y --no-install-recommends libsystemd-dev \
	&& rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY go.mod go.sum ./
# The cache mounts keep modules and compiled packages between builds on one
# builder, shared by both Dockerfiles, so a source change recompiles only what it
# touches. They never enter a layer, and a fresh builder (CI) starts empty.
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY . .
# Optional pipelines ride POSITIVE build tags and the default here is the full
# set, so this image is exactly what it has always been (see the Makefile's
# TAGS). Dropping `journald` from TAGS builds a cgo-free agent — but then build
# Dockerfile.static, which puts it on a smaller base instead of shipping
# libsystemd for nothing. `make image` does that by itself for a TAGS without
# journald (and `make image-static` is that case); only a direct `docker build`
# of this file needs telling.
ARG TAGS=journald,azure,events
# The version both binaries report (internal/obs.Version: the startup line's
# version= and the service.version resource attribute). .dockerignore keeps
# .git out of the build context, so without it they cannot derive one and say
# "unknown"; `make image` passes `git describe`, a release passes its tag.
ARG VERSION=""
# The metadata service is fully static; the agent is cgo when it carries the
# journald pipeline (it links libsystemd) and static otherwise.
# -ldflags="-s -w" strips the symbol table and DWARF (~30% smaller image):
# the release binary is never attached to a debugger, and Go panic stack
# traces are UNAFFECTED — the runtime reads pclntab, which -s/-w never remove
# (only external debuggers like delve/gdb lose out). `make build` stays
# unstripped for local debugging.
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
	CGO_ENABLED=0 go build -trimpath -tags "$TAGS" \
	-ldflags="-s -w -X github.com/JohanLindvall/kubescrape/internal/obs.Version=$VERSION" -o /kubescrape ./cmd/kubescrape
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
	case "$TAGS" in *journald*) CGO=1 ;; *) CGO=0 ;; esac; \
	CGO_ENABLED=$CGO go build -trimpath -tags "$TAGS" \
	-ldflags="-s -w -X github.com/JohanLindvall/kubescrape/internal/obs.Version=$VERSION" -o /kubescrape-agent ./cmd/kubescrape-agent

# Stage libsystemd and its runtime dependencies under a MIRRORED tree instead of
# COPYing /usr/lib/x86_64-linux-gnu/* straight across: Debian's multiarch path is
# architecture-specific on both ends, so the hardcoded triplet made this image
# unbuildable on an arm64 host ("not found" at the COPY, hence no `make image`
# and no `make e2e` there) — the architecture hack/cluster-up.sh and
# hack/ensure-helm.sh both go out of their way to support. The directory is
# derived from where libsystemd actually is, and a library ON THE LIST below that
# goes missing fails the build loudly (the cp matches nothing). The list itself
# is kept by hand, so that is all the build can promise: a NEW dependency
# libsystemd picks up in a base-image bump is not on it, builds fine, and ships
# an agent the dynamic linker refuses to start. CI's `image` job is what catches
# that — it builds this image and starts both binaries inside it.
RUN set -eu; \
	dir="$(dirname "$(ls /usr/lib/*-linux-gnu/libsystemd.so.0 | head -n1)")"; \
	mkdir -p "/staging$dir"; \
	for lib in libsystemd.so.0 libcap.so.2 libgcrypt.so.20 libgpg-error.so.0 liblz4.so.1 liblzma.so.5 libzstd.so.1; do \
		cp -a "$dir/$lib"* "/staging$dir/"; \
	done

# distroless/base has glibc (the cgo agent needs it); static-debian12 would not
# run the agent. The agent (command: /kubescrape-agent) needs root to read
# container logs; the metadata service runs as nonroot via its securityContext.
FROM gcr.io/distroless/base-debian12
# libsystemd and its runtime dependencies for the agent's journald reader, staged
# above under their real multiarch directory so this lands in the right place on
# amd64 and arm64 alike.
COPY --from=build /staging/ /
COPY --from=build /kubescrape /kubescrape
COPY --from=build /kubescrape-agent /kubescrape-agent
ENTRYPOINT ["/kubescrape"]
