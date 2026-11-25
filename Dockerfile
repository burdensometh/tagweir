
ARG GO_IMAGE=golang:1.24.2-bookworm
FROM ${GO_IMAGE} AS source
USER root
ARG MODULE_PROXY=https://proxy.golang.org,direct
ENV PATH=/opt/forgecache-go-1.24.2/bin:$PATH GOTOOLCHAIN=local GOPROXY=${MODULE_PROXY} CGO_ENABLED=0
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal

FROM source AS check
RUN go test -mod=readonly -count=1 ./...

FROM source AS build
RUN go build -mod=readonly -trimpath -o /out/tagweir ./cmd/tagweir

FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /out/tagweir /tagweir
USER 65532:65532
ENTRYPOINT ["/tagweir"]
