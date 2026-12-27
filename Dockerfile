# One image for every ForgeFlow binary: api, worker, migrate, loadgen and the
# probe health check. The command picks the role:
#
#   docker build -t forgeflow:dev --build-arg VERSION=$(git describe --always --dirty) .
#   docker run --rm forgeflow:dev /usr/local/bin/migrate
#
# Stage 1 compiles; stage 2 is just the static binaries on distroless: no
# shell, no package manager, no compiler, running as a non-root user. Fewer
# files means fewer things to patch and less for an attacker to use.

FROM golang:1.27-alpine AS build
WORKDIR /src

# Dependencies first, in their own layer: rebuilt only when go.mod/go.sum
# change, not on every source edit.
COPY go.mod go.sum ./
RUN go mod download && go mod verify

COPY . .
ARG VERSION=dev
# CGO_ENABLED=0: fully static binaries, so they run on an image without libc.
# -trimpath: no build machine paths in the binaries. -s -w: no symbol tables
# (smaller; stack traces still work).
RUN CGO_ENABLED=0 go build -trimpath \
      -ldflags "-s -w -X forgeflow/internal/buildinfo.Version=${VERSION}" \
      -o /out/ ./cmd/api ./cmd/worker ./cmd/migrate ./cmd/loadgen ./cmd/probe

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/ /usr/local/bin/
# UID 65532; set again here so a runtime that ignores the base image's USER
# still does not run ForgeFlow as root.
USER nonroot:nonroot
# The API's port and the worker's metrics port (documentation only).
EXPOSE 8080 9101
ENTRYPOINT []
CMD ["/usr/local/bin/api"]
