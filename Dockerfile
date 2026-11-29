# syntax=docker/dockerfile:1

FROM node:24-alpine AS admin
WORKDIR /admin
COPY admin/package.json admin/package-lock.json ./
RUN npm ci
COPY admin/ ./
RUN npm run build

# The Alpine toolchain targets musl and links statically by default.
FROM rust:1.98-alpine AS build
RUN apk add --no-cache build-base
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY assets assets
COPY forks forks
COPY migrations migrations
COPY src src
COPY --from=admin /admin/build admin/build
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked \
    && mkdir -p /out/data /out/keys \
    && cp target/release/scheduler-dvm /out/

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/scheduler-dvm /usr/local/bin/scheduler-dvm
COPY deploy/docker.toml /etc/scheduler-dvm/config.toml
# Owned by the nonroot user, so named volumes mounted here start writable.
COPY --from=build --chown=65532:65532 /out/data /data
COPY --from=build --chown=65532:65532 /out/keys /keys
VOLUME ["/data", "/keys"]
EXPOSE 7777
ENTRYPOINT ["/usr/local/bin/scheduler-dvm"]
CMD ["run", "--config", "/etc/scheduler-dvm/config.toml"]
