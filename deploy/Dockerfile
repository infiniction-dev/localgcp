# Build localgcp (including the Cloud Run Jobs API) from source.
FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
# VERSION is injected by the release workflow (docker/metadata-action version
# output) so `localgcp --version` reports the released tag; defaults to "dev".
ARG VERSION=dev
RUN CGO_ENABLED=0 go build -ldflags "-s -w -X main.version=${VERSION}" -o /localgcp ./cmd/localgcp

FROM alpine:3.21
RUN apk add --no-cache ca-certificates
COPY --from=build /localgcp /usr/local/bin/localgcp
# Cloud Storage 4443 · Pub/Sub 8085 · Cloud Run (+ Jobs) 8093
EXPOSE 4443 8085 8093
ENTRYPOINT ["localgcp"]
# Default to full docker mode: with the host Docker socket mounted
# (-v /var/run/docker.sock:/var/run/docker.sock) this enables the orchestrated
# Pub/Sub emulator and real Cloud Run Jobs. localgcp detects that it is running
# in a container and reaches the sibling/job containers over a shared Docker
# network (see internal/orchestrator). Without a mounted socket it degrades
# gracefully: Pub/Sub and real Jobs are skipped (add --no-docker to silence the
# Docker-unavailable warning).
CMD ["up"]
