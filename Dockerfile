FROM golang:1.24-alpine AS builder
WORKDIR /app
COPY go.mod main.go ./
RUN go get go.mau.fi/whatsmeow@latest \
    modernc.org/sqlite@latest \
    github.com/skip2/go-qrcode@latest \
    google.golang.org/protobuf@latest \
    && go mod tidy \
    && CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o wa-gateway .

FROM alpine:3.21
RUN apk add --no-cache ca-certificates tzdata && mkdir -p /data
WORKDIR /app
COPY --from=builder /app/wa-gateway .
ENV PORT=8080
ENV DB_PATH=/data/session.db
EXPOSE 8080
CMD ["./wa-gateway"]
