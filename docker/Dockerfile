FROM rust:1.89-alpine3.22 AS builder
RUN apk add --no-cache build-base
WORKDIR /build
COPY Cargo.toml Cargo.lock ./
COPY src/ src/
RUN cargo build --release --locked && strip target/release/quarkdrive-webdav

FROM alpine:3.22
WORKDIR /app
RUN apk add --no-cache findutils su-exec \
    && addgroup -S -g 10001 app && adduser -S -D -H -u 10001 -G app app \
    && mkdir /data && chown app:app /data && chmod 700 /data \
    && ln -s /tmp /app/temp \
    && echo '0 3 * * * find /tmp -type f -amin +15 -mmin +15 -cmin +15 -delete' >> /etc/crontabs/root
COPY --from=builder /build/target/release/quarkdrive-webdav /usr/local/bin/
COPY LICENSE /app/LICENSE
EXPOSE 8080 8081
# 保留上传临时文件清理任务，服务以 app 身份运行并直接接收容器信号和参数。
ENTRYPOINT ["/bin/sh", "-c", "crond && exec su-exec app:app quarkdrive-webdav \"$@\"", "--"]
