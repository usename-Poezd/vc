FROM golang:1.26.12-bookworm@sha256:3b99e9aac875be108f84977411858dff8155b1ee26f154a4c025139f7b3353ff AS build
WORKDIR /src
COPY go.mod go.sum bridge-go.sh *.go ./
COPY patches/ patches/
COPY internal/ internal/
COPY pkg/ pkg/
COPY pb/ pb/
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 sh bridge-go.sh build -trimpath -buildvcs=false -o /bridge .

FROM alpine:3.23@sha256:469c9ea410b9215eaee7976ba6c0639039b444be8e5d638f7abbada189971eb2
RUN apk add --no-cache ca-certificates
COPY --from=build /bridge /bridge
ENTRYPOINT ["/bridge"]
