# FloodNowcast Europe — Go backend optimized for Cloud Run (scale-to-zero).

FROM golang:1.26-alpine AS builder

WORKDIR /src

# Download dependencies first for better layer caching.
COPY go.mod go.sum ./
RUN go mod download

# Copy source and build a fully static binary.
COPY . .
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
    go build -trimpath -ldflags="-s -w" -o /out/floodnowcast-backend .

# Minimal distroless image with CA certificates (needed for GCS HTTPS) and non-root user.
FROM gcr.io/distroless/static-debian12:nonroot

ENV HOST=0.0.0.0 \
    PORT=8080

COPY --from=builder /out/floodnowcast-backend /floodnowcast-backend

EXPOSE 8080

ENTRYPOINT ["/floodnowcast-backend"]
