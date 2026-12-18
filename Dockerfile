# Stage 1: Compile Core Java sources
FROM eclipse-temurin:21-jdk-alpine AS builder

WORKDIR /build
COPY src/main/java ./src/main/java

RUN mkdir -p /build/classes \
    && find src/main/java -name "*.java" > sources.txt \
    && javac -d /build/classes @sources.txt

# Stage 2: Minimal non-root JRE runtime
FROM eclipse-temurin:21-jre-alpine

RUN addgroup -S corecache && adduser -S corecache -G corecache

WORKDIR /app
COPY --from=builder /build/classes ./classes

USER corecache

ENV PROXY_PORT=7001 \
    JAVA_OPTS=""

EXPOSE 7001

HEALTHCHECK --interval=30s --timeout=3s --start-period=5s --retries=3 \
    CMD nc -z 127.0.0.1 "${PROXY_PORT}" || exit 1

ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -cp /app/classes com.corecache.proxy.server.ProxyServer \"$PROXY_PORT\""]
