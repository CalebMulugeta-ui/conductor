# The engine image. Deliberately simple for now: it packages a jar built by `./mvnw package` on the host
# (fast, reuses the local Maven cache). M8 turns this into a multi-stage build that compiles in Docker.
FROM eclipse-temurin:21-jre

# Don't run as root inside the container.
RUN useradd --system --uid 10001 conductor
WORKDIR /app
COPY conductor-server/target/conductor-server-*.jar app.jar
USER conductor

EXPOSE 8080 9090
# Size the heap from the container's memory limit rather than the host's.
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75", "-jar", "/app/app.jar"]
