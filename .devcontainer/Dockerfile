FROM python:3.15.3-slim-bookworm AS python315

FROM rust:1.101.0-bookworm

ARG TARGETARCH
ENV DEBIAN_FRONTEND=noninteractive
ENV PATH="/usr/local/cargo/bin:/usr/local/go/bin:${PATH}"

COPY --from=python315 /usr/local/bin/python3.15 /usr/local/bin/python3.15
COPY --from=python315 /usr/local/lib/libpython3.15.so.1.0 /usr/local/lib/libpython3.15.so.1.0
COPY --from=python315 /usr/local/lib/python3.15 /usr/local/lib/python3.15
RUN ldconfig && ln -s python3.15 /usr/local/bin/python3

RUN apt-get update && apt-get install -y --no-install-recommends \
      build-essential ca-certificates cmake curl git libsasl2-dev \
      protobuf-compiler unzip xz-utils zip \
    && rm -rf /var/lib/apt/lists/*

RUN rustup toolchain install 1.100.1 --profile minimal --component rustfmt --component clippy \
      --target wasm32-unknown-unknown \
    && rustup toolchain install 1.95.0 --profile minimal \
    && rustup toolchain install nightly-2026-10-03 --profile minimal \
    && rustup default 1.100.1

RUN case "$TARGETARCH" in \
      amd64) node_arch=x64; bun_arch=x64; go_arch=amd64 ;; \
      arm64) node_arch=arm64; bun_arch=aarch64; go_arch=arm64 ;; \
      *) echo "unsupported architecture: $TARGETARCH" >&2; exit 1 ;; \
    esac \
    && curl -fsSLO "https://nodejs.org/dist/v26.14.0/node-v26.14.0-linux-${node_arch}.tar.xz" \
    && tar -xJf "node-v26.14.0-linux-${node_arch}.tar.xz" -C /usr/local --strip-components=1 \
    && rm "node-v26.14.0-linux-${node_arch}.tar.xz" \
    && curl -fsSL "https://github.com/oven-sh/bun/releases/download/bun-v1.5.0/bun-linux-${bun_arch}.zip" -o /tmp/bun.zip \
    && unzip -q /tmp/bun.zip -d /tmp/bun \
    && install "/tmp/bun/bun-linux-${bun_arch}/bun" /usr/local/bin/bun \
    && rm -rf /tmp/bun /tmp/bun.zip \
    && curl -fsSL "https://go.dev/dl/go1.27.1.linux-${go_arch}.tar.gz" -o /tmp/go.tar.gz \
    && tar -xzf /tmp/go.tar.gz -C /usr/local \
    && rm /tmp/go.tar.gz

RUN python3 -m pip install --break-system-packages PyYAML==6.0.4

RUN cargo install cargo-public-api --version 0.52.0 --locked \
    && cargo install cargo-hack --version 0.6.46 --locked \
    && cargo install cargo-machete --version 0.10.1 --locked \
    && cargo install cargo-semver-checks --version 0.50.0 --locked \
    && cargo install cargo-llvm-cov --version 0.9.0 --locked \
    && cargo install cargo-deny --version 0.20.2 --locked \
    && cargo install cargo-audit --version 0.22.2 --locked \
    && cargo install cargo-mutants --version 27.1.0 --locked \
    && cargo install cargo-fuzz --version 0.13.2 --locked \
    && cargo install cargo-about --version 0.9.2 --locked --features cli \
    && cargo install wasm-bindgen-cli --version 0.2.130 --locked

RUN go install github.com/bufbuild/buf/cmd/buf@v1.76.0 \
    && go install github.com/google/osv-scanner/v2/cmd/osv-scanner@v2.6.0 \
    && mv /root/go/bin/buf /usr/local/bin/buf \
    && mv /root/go/bin/osv-scanner /usr/local/bin/osv-scanner \
    && rm -rf /root/go

RUN apt-get update && apt-get install -y --no-install-recommends clang libprotobuf-dev \
    && rm -rf /var/lib/apt/lists/*

ENV CARGO_BUILD_JOBS=2 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0

WORKDIR /workspace
