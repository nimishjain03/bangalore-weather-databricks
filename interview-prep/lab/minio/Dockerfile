# MinIO no longer publishes free pre-built images (minio/minio is gone from Docker Hub), and the
# community edition is distributed as source. This builds the server and the `mc` client from source.
# Pin versions in real use; a bank would run MinIO's commercial build or an internally approved image.
FROM golang:1.24 AS build
ENV CGO_ENABLED=0
RUN go install github.com/minio/minio@latest && go install github.com/minio/mc@latest

FROM alpine:3

COPY --from=build /go/bin/minio /go/bin/mc /usr/local/bin/
EXPOSE 9000 9001
ENTRYPOINT ["minio"]
CMD ["server", "/data", "--console-address", ":9001"]
