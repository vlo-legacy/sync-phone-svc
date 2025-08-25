# Build stage
FROM golang:1.23.4-bullseye AS builder

# Install git and ca-certificates (needed for go mod download)
RUN apt-get update && apt-get install -y git ca-certificates && rm -rf /var/lib/apt/lists/*

# Set working directory
WORKDIR /app

# Copy go mod files
COPY go.mod go.sum ./

# Download dependencies
RUN go mod download

# Copy source code
COPY . .

# Build the application
RUN CGO_ENABLED=0 GOOS=linux go build -a -installsuffix cgo -o sync-phone-consumer .

# Use the latest official Swift image
FROM golang:1.23.4-bullseye AS runner

RUN export DEBIAN_FRONTEND=noninteractive DEBCONF_NONINTERACTIVE_SEEN=true \
    && apt-get -q update \
    && apt-get -q dist-upgrade -y \
    && apt-get install -y libjemalloc-dev \
    && rm -rf /var/lib/apt/lists/*


# Create non-root user
RUN groupadd -g 1001 appgroup && \
    useradd -u 1001 -g appgroup -m -s /bin/bash sync-phone-consumer

# Set working directory
WORKDIR /app

# Copy the binary from builder stage
COPY --from=builder /app/sync-phone-consumer .

# Create result directory and set permissions
RUN mkdir -p /app/result && \
    chown -R sync-phone-consumer:appgroup /app

USER sync-phone-consumer

# Expose port (if needed for health checks)
EXPOSE 8689


# Use entrypoint script
CMD ["/app/sync-phone-consumer"]
