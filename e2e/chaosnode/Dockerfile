FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
COPY e2e/chaosnode ./e2e/chaosnode
RUN CGO_ENABLED=0 go build -o /chaosnode ./e2e/chaosnode

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /chaosnode /chaosnode
ENTRYPOINT ["/chaosnode"]
