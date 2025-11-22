# ---- Stage 1: Build the application with caching ----
FROM rust:1.90 AS builder

WORKDIR /app

# Copy only the manifests to cache dependencies
COPY Cargo.toml Cargo.lock ./
# Create a dummy src directory with an empty main.rs to build only dependencies
RUN mkdir src && echo "fn main(){}" > src/main.rs
# Build dependencies. This layer is cached and only rebuilds if Cargo.toml/lock changes.
RUN cargo build --release --features=redis,kafka

# Now copy your actual source code
COPY src ./src

# Build the application binary. This will be fast because dependencies are cached.
# We touch src/main.rs to ensure the crate is recompiled.
RUN touch src/main.rs && cargo build --release --features=redis,kafka

# ---- Stage 2: Create the final, small image ----
FROM debian:bookworm-slim

# Update package lists, install the OpenSSL runtime library, and clean up the cache
RUN apt-get update && \
    apt-get install -y libssl3 ca-certificates && \
    rm -rf /var/lib/apt/lists/*

# Set a non-root user for security
RUN groupadd --system app && useradd --system --gid app app

# Copies the 'project' binary from the builder stage
# The destination inside the container is still named 'vms' for consistency with the CMD.
COPY --from=builder /app/target/release/project /usr/local/bin/vms

USER app

# Set the binary as the entrypoint. This runs the file we just copied.
CMD ["/usr/local/bin/vms"]