# ---- build stage ----
FROM gcc:13 AS build
RUN apt-get update && apt-get install -y cmake ninja-build && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY . .
RUN cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release && cmake --build build

# ---- runtime stage ----
FROM debian:bookworm-slim
RUN useradd -r -u 10001 carde
COPY --from=build /src/build/carded /usr/local/bin/carded
USER carde
# socket + wal live on a shared volume mounted at /run/carde
ENTRYPOINT ["/usr/local/bin/carded", "--socket", "/run/carde/carde.sock", "--wal", "/run/carde/carde.wal"]
