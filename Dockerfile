# syntax=docker/dockerfile:1
# One image for every Headway role (api, worker, migrate). Static binary on distroless:
# no shell, no package manager, almost nothing for a CVE scanner to find.

FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY cmd ./cmd
COPY internal ./internal
ARG VERSION=dev
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go build -trimpath -ldflags "-s -w -X main.version=${VERSION}" -o /out/headway ./cmd/headway

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/headway /headway
USER nonroot:nonroot
EXPOSE 8080
# Exec form: the Go process is PID 1 and receives SIGTERM directly, so graceful drain runs.
ENTRYPOINT ["/headway"]
