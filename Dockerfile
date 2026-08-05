# syntax=docker/dockerfile:1

# ---------------------------------------------------------------------
# Stage 1: build.
# Dependencies are downloaded in their own layer so code edits do not
# invalidate the module cache on every rebuild.
# ---------------------------------------------------------------------
FROM golang:1.23-alpine AS build

WORKDIR /src

# Needed by the race detector (CGO) in the test stage.
RUN apk add --no-cache gcc musl-dev

COPY go.mod go.sum* ./
RUN go mod download

COPY . .

# CGO off for the shipped binary: a fully static binary runs on scratch
# with no libc. -trimpath and -ldflags -s -w keep the image small and the
# build reproducible.
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" \
        -o /out/server ./cmd/server && \
    CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" \
        -o /out/loadgen ./cmd/loadgen

# ---------------------------------------------------------------------
# Stage 2: test.
# Built only when explicitly targeted (docker compose run tests), so a
# normal `up --build` is not slowed down by the race detector.
# ---------------------------------------------------------------------
FROM build AS test
# CGO is required for -race.
ENV CGO_ENABLED=1
CMD ["go", "test", "-race", "-count=1", "-v", "./..."]

# ---------------------------------------------------------------------
# Stage 3: runtime.
# Distroless-style: no shell, no package manager, non-root.
# ---------------------------------------------------------------------
FROM alpine:3.20 AS runtime

# ca-certificates for any outbound TLS; wget for the compose healthcheck.
RUN apk add --no-cache ca-certificates wget && \
    adduser -D -u 10001 app

COPY --from=build /out/server  /usr/local/bin/server
COPY --from=build /out/loadgen /usr/local/bin/loadgen

USER app
EXPOSE 8080

# The dashboard and migrations are embedded in the binary / mounted by
# compose, so there is nothing else to copy.
ENTRYPOINT ["/usr/local/bin/server"]
