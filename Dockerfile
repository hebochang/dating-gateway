# syntax=docker/dockerfile:1
FROM golang:1.27.4-bookworm AS build
WORKDIR /workspace/app
COPY . .
COPY --from=shared go.mod go.sum /workspace/dating-shared/
COPY --from=shared api /workspace/dating-shared/api
COPY --from=shared auth /workspace/dating-shared/auth
COPY --from=shared config /workspace/dating-shared/config
COPY --from=shared dependencies /workspace/dating-shared/dependencies
COPY --from=shared gen /workspace/dating-shared/gen
COPY --from=shared health /workspace/dating-shared/health
COPY --from=shared service /workspace/dating-shared/service
COPY --from=shared tlsutil /workspace/dating-shared/tlsutil
RUN go mod edit -replace=github.com/99xiangqin/dating-shared=../dating-shared
RUN GOMAXPROCS=2 CGO_ENABLED=0 go build -p=2 -trimpath -ldflags="-s -w" -o /out/server ./cmd/server

FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /out/server /app/server
WORKDIR /app
USER 10001:10001
EXPOSE 8080 8081 9091 9393
ENTRYPOINT ["/app/server"]
CMD ["-f", "/app/config.yaml"]
