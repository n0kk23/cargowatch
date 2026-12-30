# syntax=docker/dockerfile:1

FROM --platform=$BUILDPLATFORM golang:1.27.5-alpine AS build
ARG TARGETOS
ARG TARGETARCH
ARG VERSION=(devel)
WORKDIR /src

COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download

COPY cmd/ cmd/
COPY deploy/migrate/ deploy/migrate/
COPY internal/ internal/
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -mod=readonly -trimpath -ldflags "-X main.version=$VERSION" -o /out/cargowatch ./cmd/cargowatch && \
    CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -mod=readonly -trimpath -o /out/cargowatch-migrate ./deploy/migrate

FROM debian:bookworm-slim AS debian
COPY --link --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --link --from=build /out/cargowatch /usr/local/bin/cargowatch
COPY --link --from=build /out/cargowatch-migrate /usr/local/bin/cargowatch-migrate
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/cargowatch"]
CMD ["-listen", "0.0.0.0:8080"]

FROM gcr.io/distroless/static-debian12:nonroot AS distroless
COPY --link --from=build /out/cargowatch /usr/local/bin/cargowatch
COPY --link --from=build /out/cargowatch-migrate /usr/local/bin/cargowatch-migrate
ENTRYPOINT ["/usr/local/bin/cargowatch"]
CMD ["-listen", "0.0.0.0:8080"]
