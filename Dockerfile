# Two images:
#   docker build -t axe .                         sandboxd's runtime image, with axed in its place
#   docker build -t axe:static --target static .  the static binaries alone, to COPY into any image
# The base tag matches rust-toolchain.toml, which rustup reads in the build.
FROM rust:1.100.0-alpine AS build
RUN apk add --no-cache musl-dev
WORKDIR /src
COPY rust-toolchain.toml .
RUN rustup toolchain install
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked -p axed -p axectl \
 && cp target/release/axed target/release/axectl /

FROM scratch AS static
COPY --from=build /axed /axectl /
ENTRYPOINT ["/axed"]

# Matches sandboxd's image, so its manifests work unchanged: the same base,
# user, workspace and ports, and /usr/local/bin/sandboxd for templates that
# copy the binary out into another image. The binary is static, so the copy
# runs anywhere.
FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates procps \
    && rm -rf /var/lib/apt/lists/*
COPY --from=build /axed /axectl /usr/local/bin/
RUN ln -s axed /usr/local/bin/sandboxd \
    && mkdir -p /workspace && chown 1000:1000 /workspace
WORKDIR /workspace
USER 1000
EXPOSE 8080 9090
ENTRYPOINT ["/usr/local/bin/axed"]
