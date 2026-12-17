FROM golang:1.25.10@sha256:cd05a378aaf011e8056745363e5c40f4f2bef0fa4d9bf19b9c38316079c332ff AS litestream

ARG LITESTREAM_V3_VERSION=0.3.13-zero.11

WORKDIR /src/
RUN git clone --depth 1 --branch v${LITESTREAM_V3_VERSION}  https://github.com/rocicorp/litestream.git
WORKDIR /src/litestream/

# Force use of the toolchain bundled in the builder image so the resulting
# binary is compiled with Go 1.25.10 stdlib (fixes CVE-2025-68121 and a
# cluster of HIGH stdlib CVEs that affect any older toolchain pinned by
# the cloned go.mod's `toolchain` directive).
ENV GOTOOLCHAIN=local

RUN --mount=type=cache,target=/root/.cache/go-build \
	--mount=type=cache,target=/go/pkg \
	go build -ldflags "-s -w -X 'main.Version=${LITESTREAM_V3_VERSION}' -extldflags '-static'" -tags osusergo,netgo,sqlite_omit_load_extension -o /usr/local/bin/litestream ./cmd/litestream

FROM golang:1.26.12@sha256:5f240956f965ebed294243ca174e775f8357e25d3a7bce8923d69c0909b08f7f AS litestream-v5

ARG LITESTREAM_V5_VERSION=0.5.18-zero.20

WORKDIR /src/
RUN git clone --depth 1 --branch v${LITESTREAM_V5_VERSION} https://github.com/rocicorp/litestream.git
WORKDIR /src/litestream

# Build litestream binary
RUN --mount=type=cache,target=/root/.cache/go-build \
	--mount=type=cache,target=/go/pkg \
	go build -ldflags "-s -w -X 'main.Version=${LITESTREAM_V5_VERSION}' -extldflags '-static'" -tags osusergo,netgo,sqlite_omit_load_extension -o /usr/local/bin/litestream ./cmd/litestream

# Install the zero package natively on $BUILDPLATFORM, then copy node_modules
# into the per-target-platform runtime stage below. Running Node/pnpm under
# QEMU for the non-native arch was slow and intermittently crashed V8 with
# SIGILL ("qemu: uncaught target signal 4"). This is safe to do cross-arch
# because the install compiles no native code: zero-sqlite3 bundles prebuilds
# for every platform (node-gyp-build picks one at load time), and
# supportedArchitectures below makes pnpm fetch the target's platform-specific
# optional deps (e.g. @oxfmt/binding-linux-arm64-musl) alongside the host's,
# which postinstall scripts like esbuild's need to validate themselves.
FROM --platform=$BUILDPLATFORM node:24.24.0-alpine3.24@sha256:0a86784c21bbebb1d901d01fcfb06659da580c0d7e81a712d93e4fa2fb3a89f0 AS deps

ARG ZERO_VERSION
ARG ZERO_PACKAGE
ARG TARGETARCH

RUN test -n "$ZERO_VERSION"

# Install pnpm via corepack (bundled with Node). Matches the monorepo's
# packageManager field. pnpm's build-script allowlist (v10+) blocks lifecycle
# scripts from transitive deps unless explicitly opted in, shrinking the
# postinstall supply-chain surface to packages we name below.
RUN corepack enable && corepack prepare pnpm@11.11.0 --activate

RUN mkdir -p /opt/app
WORKDIR /opt/app

RUN cat > package.json <<'EOF'
{
  "name": "zero-runtime",
  "private": true
}
EOF

# Allowlist for lifecycle scripts, in pnpm-workspace.yaml because pnpm 11 no
# longer reads the `pnpm` field from package.json. zero-sqlite3's `install`
# script is node-gyp-build, which only checks for a bundled prebuild. esbuild is
# pulled in transitively via tsx and validates its platform binary in
# postinstall; keep it allowlisted unless runtime testing confirms tsx is never
# invoked. protobufjs is pulled in by OpenTelemetry's gRPC exporters and runs a
# postinstall script.
RUN case "$TARGETARCH" in \
		amd64) NODE_ARCH=x64 ;; \
		arm64) NODE_ARCH=arm64 ;; \
		*) echo "unsupported TARGETARCH: $TARGETARCH" >&2; exit 1 ;; \
	esac && \
	cat > pnpm-workspace.yaml <<EOF
allowBuilds:
  '@rocicorp/zero-sqlite3': true
  esbuild: true
  protobufjs: true
minimumReleaseAgeExclude:
  - ws@8.23.2
  - '@rocicorp/zero-sqlite3@1.2.1'
overrides:
  ws@>=8.0.0 <8.23.2: ^8.23.2
  # gcp-metadata 8 pins gaxios 7.1.3, which still pulls in vulnerable glob and
  # minimatch through rimraf. Later gaxios 7 releases remove that dependency.
  'gcp-metadata@8>gaxios': ^7.3.1
  # CloudEvents 10 still requires uuid 8; its v4 API is compatible with 11.
  'cloudevents@10>uuid': ^11.1.1
patchedDependencies:
  postgres@3.4.7: patches/postgres@3.4.7.patch
supportedArchitectures:
  os: [linux]
  cpu: [current, $NODE_ARCH]
  libc: [musl]
fetchRetries: 5
updateNotifier: false
EOF

COPY patches/ patches/
COPY pkgs/ /tmp/pkgs/

# Install zero package based on install source format (tarball or pnpm)
RUN ZERO_INSTALL_SOURCE="${ZERO_PACKAGE:-$ZERO_VERSION}" && \
  if echo "$ZERO_INSTALL_SOURCE" | grep -q "\.tgz$"; then \
    FILENAME=$(basename "$ZERO_INSTALL_SOURCE") && \
    echo "Installing from local tarball $FILENAME" && \
    cp "/tmp/pkgs/$FILENAME" . && \
    pnpm add ./$FILENAME && \
    rm -rf /tmp/pkgs ./$FILENAME; \
  else \
    echo "Installing from npm @rocicorp/zero@$ZERO_INSTALL_SOURCE" && \
    pnpm add @rocicorp/zero@${ZERO_INSTALL_SOURCE}; \
  fi

FROM node:24.24.0-alpine3.24@sha256:0a86784c21bbebb1d901d01fcfb06659da580c0d7e81a712d93e4fa2fb3a89f0

ARG ZERO_VERSION

RUN apk add --update curl
RUN apk add --no-cache readline readline-dev

WORKDIR /opt/app
COPY --from=deps /opt/app/ /opt/app/

# Put zero's bin shims on PATH so `zero-cache` resolves without npx.
ENV PATH="/opt/app/node_modules/.bin:${PATH}"

# Copy litestream executable and config.yml
COPY --from=litestream /usr/local/bin/litestream /usr/local/bin/litestream
COPY --from=litestream-v5 /usr/local/bin/litestream /usr/local/bin/litestream-v5
COPY --from=deps /opt/app/node_modules/@rocicorp/zero/out/zero-cache/src/services/litestream/config.yml /etc/litestream.yml
COPY --from=deps /opt/app/node_modules/@rocicorp/zero/out/zero-cache/src/services/litestream/config-v5.yml /etc/litestream-v5.yml

ENV ZERO_LITESTREAM_EXECUTABLE=/usr/local/bin/litestream
ENV ZERO_LITESTREAM_EXECUTABLE_V5=/usr/local/bin/litestream-v5
ENV ZERO_LITESTREAM_CONFIG_PATH=/etc/litestream.yml
ENV ZERO_LITESTREAM_CONFIG_PATH_V5=/etc/litestream-v5.yml
ENV ZERO_LOG_FORMAT=json
ENV ZERO_SERVER_VERSION=${ZERO_VERSION}
ENV ZERO_IN_CONTAINER=1

EXPOSE 4848 4849
ENTRYPOINT ["/bin/sh", "-c"]
CMD ["zero-cache"]
