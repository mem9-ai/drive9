# syntax=docker/dockerfile:1

FROM golang:1.24-alpine AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY *.go ./
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/zeroclick-gateway .

FROM alpine:3.21
RUN apk add --no-cache ca-certificates && adduser -D -u 10001 gateway
USER gateway
WORKDIR /var/lib/zeroclick-gateway
COPY --from=builder /out/zeroclick-gateway /usr/local/bin/zeroclick-gateway
EXPOSE 8090
ENV LISTEN_ADDR=":8090" \
    STATE_FILE="/var/lib/zeroclick-gateway/state.json" \
    DRIVE9_REGION_CODE="aws-us-east-1" \
    DRIVE9_SERVER="https://aws-us-east-1.drive9.ai"
ENTRYPOINT ["/usr/local/bin/zeroclick-gateway"]
