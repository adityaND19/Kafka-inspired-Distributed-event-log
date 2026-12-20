# Multi-stage Docker build for Kafka-Lite
FROM golang:1.23-alpine AS builder

WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -o /bin/coordinator ./cmd/coordinator
RUN CGO_ENABLED=0 GOOS=linux go build -o /bin/broker ./cmd/broker
RUN CGO_ENABLED=0 GOOS=linux go build -o /bin/kafka-cli ./cmd/cli

FROM alpine:3.19
RUN apk --no-cache add ca-certificates bash

WORKDIR /app
COPY --from=builder /bin/coordinator /usr/local/bin/coordinator
COPY --from=builder /bin/broker /usr/local/bin/broker
COPY --from=builder /bin/kafka-cli /usr/local/bin/kafka-cli

EXPOSE 8000 9091 9092 9093
CMD ["broker"]
