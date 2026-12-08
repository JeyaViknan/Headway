# syntax=docker/dockerfile:1
# One image for every Headway role (api, worker, migrate). Static binary on distroless:
# no shell, no package manager, almost nothing for a CVE scanner to find.

# The runtime base is a build argument only so `make demo-cve-gate` can swap in a base with
# known critical CVEs and show the scan blocking it.
ARG RUNTIME_BASE=gcr.io/distroless/static-debian12:nonroot

FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY cmd ./cmd
COPY internal ./internal
ARG VERSION=dev
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go build -trimpath -ldflags "-s -w -X main.version=${VERSION}" -o /out/headway ./cmd/headway

FROM ${RUNTIME_BASE}
COPY --from=build /out/headway /headway
USER 65532:65532
EXPOSE 8080
# Exec form: the Go process is PID 1 and receives SIGTERM directly, so graceful drain runs.
ENTRYPOINT ["/headway"]
