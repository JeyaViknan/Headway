# The harness image: the mock partner and the scenario runner. It is based on the Docker
# CLI image because the rolling-deploy and chaos scenarios drive the stack through the
# Docker socket (docker compose up, kill, pause).
FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod ./
COPY . .
RUN --mount=type=cache,target=/root/.cache/go-build CGO_ENABLED=0 go build -trimpath -o /harness ./cmd/harness

FROM docker:27-cli
COPY --from=build /harness /usr/local/bin/harness
ENTRYPOINT ["harness"]
