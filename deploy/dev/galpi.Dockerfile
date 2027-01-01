# Build from the module root with BuildKit.
FROM --platform=$BUILDPLATFORM docker.io/library/golang:1.27.5@sha256:69a66737734b5ce5a8fd0d5f4a6f2cfa052d4c5771d9617947b0603680551deb AS build
WORKDIR /src
ENV CGO_ENABLED=0 \
    GOTOOLCHAIN=local \
    GOFLAGS=-mod=readonly
COPY go.mod go.sum ./
COPY pkg/peercache/go.mod ./pkg/peercache/
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY . .
ARG TARGETOS
ARG TARGETARCH
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    GOOS=$TARGETOS GOARCH=$TARGETARCH go build -tags s3,gcs,azure -trimpath -ldflags="-s -w -buildid=" -o /out/galpi ./cmd/galpi

FROM gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab
COPY --from=build /out/galpi /usr/local/bin/galpi
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/galpi"]
