FROM eclipse-temurin:27.0.1.1_4-jdk-resolute AS build
WORKDIR /build
COPY . .
RUN --mount=type=cache,target=/root/.m2,sharing=locked \
    ./mvnw -B -ntp -pl durque-server -am -Dmaven.test.skip=true package

FROM eclipse-temurin:27.0.1.1_4-jre-alpine-3.24 AS runtime
RUN addgroup -S durque && adduser -S -G durque durque
WORKDIR /app
USER durque:durque
EXPOSE 8080
HEALTHCHECK --interval=10s --timeout=4s --start-period=40s --retries=3 \
    CMD wget -q -T 3 -O /dev/null "http://127.0.0.1:${SERVER_PORT:-8080}/actuator/health" || exit 1
ENTRYPOINT ["java", "-jar", "/app/durque-server.jar"]

# Build this target with durque-server/target as context to deploy the tested JAR.
FROM runtime AS verified
COPY durque-server.jar ./

FROM runtime AS server
COPY --from=build /build/durque-server/target/durque-server.jar ./durque-server.jar
