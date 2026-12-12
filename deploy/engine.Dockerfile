# syntax=docker/dockerfile:1
# The engine image (SPEC §9). Multi-stage: compile with the JDK and the Maven wrapper inside Docker, then ship
# only a JRE and the app. Anyone (CI, a teammate, a cluster build) gets the same image from a clean checkout,
# with no Java or Maven on the host.
#   docker build -f deploy/engine.Dockerfile -t conductor-engine .        (from the repo root)

# ---------- 1. Build ----------
FROM eclipse-temurin:21-jdk AS build
WORKDIR /src

# Wrapper and POMs first: this layer only changes when dependencies change.
COPY mvnw ./
COPY .mvn .mvn
COPY pom.xml ./
COPY conductor-core/pom.xml conductor-core/
COPY conductor-proto/pom.xml conductor-proto/
COPY conductor-server/pom.xml conductor-server/
COPY conductor-testkit/pom.xml conductor-testkit/

COPY conductor-core/src conductor-core/src
COPY conductor-proto/src conductor-proto/src
COPY conductor-server/src conductor-server/src

# The cache mount keeps ~/.m2 between builds (BuildKit), so a source change doesn't re-download every
# dependency. Tests are skipped here: they need Docker (Testcontainers) and already ran in `mvnw verify`.
RUN --mount=type=cache,target=/root/.m2 \
    ./mvnw -B -ntp -pl conductor-server -am package -DskipTests \
 && cp conductor-server/target/conductor-server-*.jar /app.jar

# Split the fat jar into layers (dependencies, Spring Boot loader, snapshot deps, our classes). Each becomes
# its own image layer below, so a code change ships a few hundred KB instead of the whole ~60 MB jar.
WORKDIR /extract
RUN java -Djarmode=tools -jar /app.jar extract --layers --launcher --destination .

# ---------- 2. Run ----------
FROM eclipse-temurin:21-jre

# Don't run as root inside the container. A fixed numeric UID lets Kubernetes enforce runAsNonRoot.
RUN useradd --system --uid 10001 conductor
WORKDIR /app
COPY --from=build /extract/dependencies/ ./
COPY --from=build /extract/spring-boot-loader/ ./
COPY --from=build /extract/snapshot-dependencies/ ./
COPY --from=build /extract/application/ ./
USER 10001

EXPOSE 8080 9090
# Size the heap from the container's memory limit rather than the host's.
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75", "org.springframework.boot.loader.launch.JarLauncher"]
