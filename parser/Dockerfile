# syntax=docker/dockerfile:1

ARG GO_VERSION=1.24.5

FROM golang:${GO_VERSION}-bookworm AS builder

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY cmd/ ./cmd/
COPY internal/ ./internal/

ARG VERSION=dev
ARG COMMIT=unknown
ARG BUILD_DATE=unknown
ARG SCHEMA_VERSION=bronze_parser_v1.1

RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build \
    -trimpath \
    -ldflags="-s -w -X main.version=${VERSION} -X main.commit=${COMMIT} -X main.buildDate=${BUILD_DATE} -X main.schemaVersion=${SCHEMA_VERSION}" \
    -o /out/bronze_parser \
    ./cmd/bronze_parser

FROM scratch

COPY --from=builder /out/bronze_parser /bronze_parser

WORKDIR /work
ENTRYPOINT ["/bronze_parser"]
