FROM maven:3.9.6-eclipse-temurin-17 AS build
WORKDIR /app
COPY . .
RUN mvn -q -pl worker -am clean package -DskipTests

FROM eclipse-temurin:17-jre-jammy
WORKDIR /app
RUN groupadd -r appgroup && useradd -r -g appgroup -d /app -s /sbin/nologin appuser \
 && mkdir -p /data && chown -R appuser:appgroup /data /app
COPY --from=build --chown=appuser:appgroup /app/worker/target/worker.jar app.jar
USER appuser
EXPOSE 7000 5701
ENV JAVA_TOOL_OPTIONS="-Dfile.encoding=UTF-8 -Xmx512m" \
    SQLITE_DB_PATH="/data/index.db" DATALAKE_PATH="/data/datalake"
ENTRYPOINT ["java", "--add-modules", "java.se", "--add-exports", "java.base/jdk.internal.ref=ALL-UNNAMED", "--add-opens", "java.base/java.lang=ALL-UNNAMED", "--add-opens", "java.base/sun.nio.ch=ALL-UNNAMED", "--add-opens", "java.management/sun.management=ALL-UNNAMED", "--add-opens", "jdk.management/com.sun.management.internal=ALL-UNNAMED", "-jar", "/app/app.jar"]
