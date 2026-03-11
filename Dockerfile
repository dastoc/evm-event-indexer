FROM golang:1.24-alpine AS builder

RUN apk add --no-cache git

WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download

COPY . .

# Build both binaries.
RUN CGO_ENABLED=0 go build -o /worker ./cmd/worker
RUN CGO_ENABLED=0 go build -o /api ./cmd/api

# Runtime image.
FROM gcr.io/distroless/static-debian12:nonroot

COPY --from=builder /worker /worker
COPY --from=builder /api /api

# Default entrypoint is the worker; override in docker-compose for the API.
ENTRYPOINT ["/worker"]
