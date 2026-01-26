FROM golang:1.23-alpine AS builder
WORKDIR /app
COPY go.mod go.sum* ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -ldflags='-w -s' -o worker ./cmd/worker

FROM alpine:latest
WORKDIR /app
RUN apk --no-cache add ca-certificates curl
COPY --from=builder /app/worker .
RUN chown -R nobody:nobody /app
USER nobody

CMD ["./worker"]
