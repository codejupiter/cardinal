# ---- build stage ----
FROM golang:1.22-bookworm AS build
WORKDIR /src
COPY go.mod ./
COPY . .
# Stdlib-only module: no network fetch needed. Static binary for distroless.
RUN CGO_ENABLED=0 go build -ldflags="-s -w" -o /out/cardinal ./cmd/cardinal && \
    CGO_ENABLED=0 go build -ldflags="-s -w" -o /out/cardctl  ./cmd/cardctl

# ---- runtime stage ----
FROM gcr.io/distroless/static-debian12
COPY --from=build /out/cardinal /usr/local/bin/cardinal
COPY --from=build /out/cardctl  /usr/local/bin/cardctl
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/cardinal", "--listen", ":8080", "--engine", "/run/carde/carde.sock"]
