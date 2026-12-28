FROM eclipse-temurin:27.0.1.1_4-jdk-resolute@sha256:3240edc68020ae7017f807988f1cae752b5d083879a351c1f28dc6b270a084a2 AS build
WORKDIR /build
COPY . .
RUN --mount=type=cache,target=/root/.m2,sharing=locked \
    ./mvnw -B -ntp --strict-checksums -pl durque-server -am -Dmaven.test.skip=true package

FROM eclipse-temurin:27.0.1.1_4-jre-alpine-3.24@sha256:51f686a5322c0b762dff27e8e94b4b6582d7e71321d3a23b1f3c53b4078aabc5 AS runtime
RUN addgroup -S durque && adduser -S -G durque durque
WORKDIR /app
USER durque:durque
EXPOSE 8080
HEALTHCHECK --interval=10s --timeout=4s --start-period=40s --retries=3 \
    CMD wget -q -T 3 -O /dev/null "http://127.0.0.1:${SERVER_PORT:-8080}/actuator/health" || exit 1
ENTRYPOINT ["java", "-jar", "/app/durque-server.jar"]

# Build this target with durque-server/target as context to deploy the tested JAR.
FROM runtime AS verified
COPY --chmod=0444 durque-server.jar ./

FROM runtime AS server
COPY --from=build --chmod=0444 /build/durque-server/target/durque-server.jar ./durque-server.jar
