# syntax=docker/dockerfile:1

# Build stage
FROM golang:1.25.5-alpine AS builder
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -o /producer

# Final stage
FROM alpine:latest
COPY --from=builder /producer /producer
EXPOSE 3000
CMD ["/producer"]
