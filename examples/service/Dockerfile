# Build from the repository root so the rdb module is in the build context:
#
#   docker build -f examples/service/Dockerfile -t rdb-service .

FROM golang:1.27 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
# rdb needs no CGO, so the binary is static and runs in an empty image.
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/service ./examples/service
# Directories the unprivileged runtime user must be able to write to. SQLite
# uses /tmp for temporary files of large queries.
RUN mkdir -p /out/data /out/tmp && chmod 1777 /out/tmp

FROM scratch
COPY --from=build /out/service /service
COPY --from=build --chown=65532:65532 /out/data /data
COPY --from=build /out/tmp /tmp
USER 65532:65532
ENV DATA_DIR=/data
VOLUME /data
EXPOSE 7000 8080
HEALTHCHECK --interval=5s --timeout=4s --start-period=10s --retries=3 CMD ["/service", "healthcheck"]
ENTRYPOINT ["/service"]
