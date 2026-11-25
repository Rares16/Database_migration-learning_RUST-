# Two-stage build. The first stage has the whole Rust toolchain and is large;
# nothing from it reaches the image you ship. The second stage starts from
# almost nothing and receives only the compiled binary.
#
# You will need to change very little here. The parts to read carefully are the
# two ENV lines, which stamp the version information into the binary at compile
# time, and the ENTRYPOINT, which must still start your program.

# ---- stage 1: compile -------------------------------------------------------
FROM rust:1.98-alpine AS build
RUN apk add --no-cache musl-dev
WORKDIR /src

# COMMIT and BUILT_AT are supplied by the CI workflow; see .github/workflows/ci.yml.
ARG COMMIT=unknown
ARG BUILT_AT=unknown

# src/version.rs reads these with option_env!, which resolves at compile time.
ENV ATAD_COMMIT=$COMMIT
ENV ATAD_BUILT_AT=$BUILT_AT

# Copy the manifest first and build only the dependencies. Docker caches that
# layer, so editing your source does not rebuild the whole dependency tree —
# which matters a great deal in Rust.
COPY Cargo.toml Cargo.lock* ./
RUN mkdir src && echo "fn main() {}" > src/main.rs \
    && cargo build --release \
    && rm -rf src

COPY . .
# Touch main.rs so cargo notices the real sources replaced the stub.
RUN touch src/main.rs && cargo build --release

# ---- stage 2: run -----------------------------------------------------------
FROM alpine:3.21

LABEL org.opencontainers.image.title="Database Migration Manager" \
      org.opencontainers.image.authors="Dodenciu Rares <rares.dodenciu@student.upt.ro>" \
      org.opencontainers.image.source="https://github.com/Rares16/Database_migration-learning_RUST-.git"

# Run as an unprivileged user. A container process that does not need root
# should not have it.
RUN adduser -D -u 10001 app

COPY --from=build /src/target/release/atad-project /usr/local/bin/app
USER app

# Every project is a service on 8080; the contract requires this line.
EXPOSE 8080

ENTRYPOINT ["/usr/local/bin/app"]
