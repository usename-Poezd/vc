FROM golang:1.26-bookworm@sha256:3b99e9aac875be108f84977411858dff8155b1ee26f154a4c025139f7b3353ff AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 go build -mod=readonly -trimpath -o /node-agent ./cmd/node-agent

FROM scratch
COPY --from=build /node-agent /node-agent
USER 65532:65532
ENTRYPOINT ["/node-agent"]
