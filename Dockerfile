# syntax=docker/dockerfile:1

FROM ubuntu:24.04 AS builder
WORKDIR /src

ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update && apt-get install -y --no-install-recommends \
        build-essential \
        cmake \
        ninja-build \
        libpq-dev \
        nlohmann-json3-dev \
        libgtest-dev \
        pkg-config \
    && rm -rf /var/lib/apt/lists/*

COPY CMakeLists.txt ./
COPY src ./src
COPY cmd ./cmd
COPY tests ./tests
COPY migrations ./migrations

RUN cmake -B /build -G Ninja \
        -DCMAKE_BUILD_TYPE=Release \
        -DCHRONOQUEUE_BUILD_TESTS=ON \
    && cmake --build /build -j"$(nproc)" \
    && ctest --test-dir /build -R unit_tests --output-on-failure

FROM ubuntu:24.04
WORKDIR /app

ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update && apt-get install -y --no-install-recommends \
        bash \
        ca-certificates \
        curl \
        libpq5 \
        postgresql-client \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /build/bin/api /app/bin/api
COPY --from=builder /build/bin/worker /app/bin/worker
COPY --from=builder /build/bin/bench /app/bin/bench
COPY migrations /app/migrations
COPY scripts/chaos_test.sh /app/scripts/chaos_test.sh

RUN sed -i 's/\r$//' /app/scripts/chaos_test.sh \
    && chmod +x /app/scripts/chaos_test.sh /app/bin/api /app/bin/worker /app/bin/bench

EXPOSE 8080
CMD ["/app/bin/api"]
