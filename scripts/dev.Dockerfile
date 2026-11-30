# RUST_VERSION comes from rust-toolchain.toml (see scripts/dev).
ARG RUST_VERSION
FROM rust:${RUST_VERSION}-bookworm
RUN rustup component add clippy rustfmt
