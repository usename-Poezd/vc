FROM golang:1.26.12-bookworm@sha256:3b99e9aac875be108f84977411858dff8155b1ee26f154a4c025139f7b3353ff AS build
WORKDIR /src
COPY services/livekit/ services/livekit/
COPY services/bridge/internal/audio/selector.go services/bridge/internal/audio/
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 sh services/livekit/livekit-go.sh build -trimpath -buildvcs=false -o /livekit-server ./cmd/server

FROM alpine:3.23@sha256:469c9ea410b9215eaee7976ba6c0639039b444be8e5d638f7abbada189971eb2
COPY --from=build /livekit-server /livekit-server
ENTRYPOINT ["/livekit-server"]
