# Um Dockerfile, duas imagens: docker build --target api|worker .

FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/api ./cmd/api \
 && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/worker ./cmd/worker

# Mesmo usuário (uid 10001) nas duas imagens: o volume /data é compartilhado.
FROM alpine:3.22 AS base
RUN adduser -D -u 10001 app && mkdir -p /data && chown app /data
USER app
VOLUME /data
ENV DATA_DIR=/data

FROM base AS api
COPY --from=build /out/api /usr/local/bin/api
EXPOSE 8080
HEALTHCHECK --interval=10s --timeout=3s CMD wget -qO- http://localhost:8080/health || exit 1
ENTRYPOINT ["api"]

FROM base AS worker
USER root
RUN apk add --no-cache ffmpeg
USER app
COPY --from=build /out/worker /usr/local/bin/worker
EXPOSE 9100
HEALTHCHECK --interval=10s --timeout=3s CMD wget -qO- http://localhost:9100/health || exit 1
ENTRYPOINT ["worker"]
