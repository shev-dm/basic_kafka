FROM golang:1.24-bookworm AS build
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates pkg-config librdkafka-dev && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ENV CGO_ENABLED=1
RUN go build -o /app/app ./cmd/main.go

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates librdkafka1 && rm -rf /var/lib/apt/lists/*
RUN useradd -m -u 10001 appuser
USER appuser
WORKDIR /app
COPY --from=build /app/app /app/app
CMD ["/app/app"]
