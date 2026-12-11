FROM golang:1.23-alpine AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -o /out/worker-notificaciones ./worker-notificaciones

FROM alpine:3.20
RUN apk add --no-cache ca-certificates wget
WORKDIR /app
COPY --from=builder /out/worker-notificaciones /app/worker-notificaciones
EXPOSE 8080
ENTRYPOINT ["/app/worker-notificaciones"]
