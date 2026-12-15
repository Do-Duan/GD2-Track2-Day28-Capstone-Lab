# MinIO build từ mã nguồn (image minio/minio đã bị gỡ khỏi Docker Hub). Phiên bản ghim theo tag release.
FROM golang:1.25-bookworm AS build
ENV CGO_ENABLED=0 GOBIN=/out GOPROXY=https://proxy.golang.org/
RUN go install github.com/minio/minio@RELEASE.2025-10-15T17-29-55Z \
 && go install github.com/minio/mc@RELEASE.2025-08-13T08-35-41Z

FROM debian:bookworm-slim
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates curl \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --system --uid 1000 --home /data minio \
 && mkdir -p /data && chown minio:minio /data
COPY --from=build /out/minio /out/mc /usr/local/bin/
USER minio
EXPOSE 9000 9001
ENTRYPOINT ["minio"]
CMD ["server", "/data", "--address", ":9000", "--console-address", ":9001"]
