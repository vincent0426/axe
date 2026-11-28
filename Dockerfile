# Static axed/axectl binaries, small enough to inject into any image:
#   COPY --from=ghcr.io/axe-rs/axe /axed /usr/local/bin/axed
FROM rust:1-alpine AS build
RUN apk add --no-cache musl-dev
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked -p axed -p axectl \
 && cp target/release/axed target/release/axectl /

FROM scratch
COPY --from=build /axed /axectl /
ENTRYPOINT ["/axed"]
