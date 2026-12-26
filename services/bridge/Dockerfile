FROM golang:1.26-bookworm@sha256:3b99e9aac875be108f84977411858dff8155b1ee26f154a4c025139f7b3353ff AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
COPY sdk-go.sh livekit.patch ./
RUN CGO_ENABLED=0 sh sdk-go.sh build -mod=readonly -trimpath -o /bridge ./cmd/bridge

FROM alpine:3.23@sha256:469c9ea410b9215eaee7976ba6c0639039b444be8e5d638f7abbada189971eb2
COPY --from=build /bridge /bridge
USER 65532:65532
ENTRYPOINT ["/bridge"]
