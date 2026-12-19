# syntax=docker/dockerfile:1
#
# Build:  docker build -t dukascopy-go .
# Run:    docker run --rm -v "$PWD:/data" --user "$(id -u):$(id -g)" dukascopy-go \
#           download --symbol eurusd --timeframe m1 --last 7d --output /data/eurusd.csv

FROM --platform=$BUILDPLATFORM golang:1.26-alpine AS build
WORKDIR /src

COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download

COPY . .
ARG TARGETOS
ARG TARGETARCH
ARG VERSION=dev
ARG COMMIT=none
ARG DATE=unknown
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath \
      -ldflags "-s -w \
        -X github.com/Nosvemos/dukascopy-go/internal/buildinfo.Version=${VERSION} \
        -X github.com/Nosvemos/dukascopy-go/internal/buildinfo.Commit=${COMMIT} \
        -X github.com/Nosvemos/dukascopy-go/internal/buildinfo.Date=${DATE}" \
      -o /out/dukascopy-go ./cmd/dukascopy-go

# Static, shell-less runtime image with CA certificates. Time zone data is
# embedded in the binary (time/tzdata).
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/dukascopy-go /usr/local/bin/dukascopy-go
# HOME points at a world-writable directory so the instrument cache also works
# when the container runs with an arbitrary --user.
ENV HOME=/tmp
WORKDIR /data
ENTRYPOINT ["dukascopy-go"]
CMD ["--help"]
