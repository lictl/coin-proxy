FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG VERSION=dev
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w -X main.version=${VERSION}" -o /coin-proxy ./cmd/coin-proxy

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /coin-proxy /coin-proxy
COPY config.example.yaml /etc/coin-proxy/config.yaml
EXPOSE 8545 9545
ENTRYPOINT ["/coin-proxy", "-config", "/etc/coin-proxy/config.yaml", "-log-json"]
