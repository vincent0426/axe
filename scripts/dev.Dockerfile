# RUST_VERSION comes from rust-toolchain.toml (see scripts/dev).
ARG RUST_VERSION
FROM rust:${RUST_VERSION}-bookworm AS dev
RUN rustup component add clippy rustfmt
COPY dev-init /usr/local/bin/dev-init
ENTRYPOINT ["dev-init"]

# scripts/fuzz: cargo-fuzz needs a nightly compiler for its sanitizers.
# FUZZ_TOOLCHAIN comes from fuzz/rust-toolchain.toml.
FROM dev AS fuzz
ARG FUZZ_TOOLCHAIN
RUN rustup toolchain install "$FUZZ_TOOLCHAIN" --profile minimal \
  && cargo install cargo-fuzz --version 0.13.2 --locked
