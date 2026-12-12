package dev.conductor.server.chaos;

import static org.awaitility.Awaitility.await;

import dev.conductor.server.ConductorServerApplication;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.testcontainers.containers.PostgreSQLContainer;

/**
 * One engine node running in its own JVM, so a test can kill it the way production kills a node:
 * {@link Process#destroyForcibly()} is SIGKILL on Linux and TerminateProcess on Windows. Nothing gets to
 * clean up, open transactions are rolled back by Postgres when the connections drop, and a response the
 * engine committed but hadn't sent yet is simply lost.
 *
 * <p>Why not stop and recreate a Spring context in the test JVM? Closing a context is a graceful shutdown
 * (in-flight calls finish, the gRPC server drains), which is exactly the case that doesn't need testing.
 *
 * <p>The child reuses the test classpath (via the CLASSPATH variable, which avoids Windows' command-line
 * length limit) and keeps the same ports across restarts, so workers reconnect to the same address the
 * way they would behind a load balancer.
 */
final class EngineProcess implements AutoCloseable {

    private static final HttpClient HTTP = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(1)).build();

    /** JVM flags for crash tests: these JVMs live for seconds, so start fast rather than run fast. */
    static final List<String> FAST_START = List.of("-Xmx512m", "-XX:TieredStopAtLevel=1");

    private final PostgreSQLContainer<?> db;
    private final String jdbcUrl;
    private final Map<String, String> properties;
    private final List<String> jvmArgs;
    private final int grpcPort = freePort();
    private final int httpPort = freePort();
    private final Path log;
    private Process process;

    EngineProcess(PostgreSQLContainer<?> db, Map<String, String> properties) {
        this(db, db.getJdbcUrl(), properties, FAST_START);
    }

    /** @param jdbcUrl a database in {@code db}'s server (e.g. a fresh one per benchmark run) */
    EngineProcess(PostgreSQLContainer<?> db, String jdbcUrl, Map<String, String> properties, List<String> jvmArgs) {
        this.db = db;
        this.jdbcUrl = jdbcUrl;
        this.properties = properties;
        this.jvmArgs = jvmArgs;
        try {
            Path dir = Files.createDirectories(Path.of("target", "engine-logs"));
            this.log = dir.resolve("engine-" + grpcPort + ".log");
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        Runtime.getRuntime().addShutdownHook(new Thread(this::kill)); // never leak a child JVM
    }

    int grpcPort() {
        return grpcPort;
    }

    URI api(String path) {
        return URI.create("http://localhost:" + httpPort + "/api/v1" + path);
    }

    URI actuator(String path) {
        return URI.create("http://localhost:" + httpPort + "/actuator" + path);
    }

    /** Launches the JVM and blocks until the readiness probe says UP. Returns the startup time. */
    Duration start() {
        long begin = System.nanoTime();
        List<String> command = new ArrayList<>();
        command.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
        command.addAll(jvmArgs);
        command.addAll(List.of(
                ConductorServerApplication.class.getName(),
                "--spring.datasource.url=" + jdbcUrl,
                "--spring.datasource.username=" + db.getUsername(),
                "--spring.datasource.password=" + db.getPassword(),
                "--server.port=" + httpPort,
                "--conductor.grpc.port=" + grpcPort,
                "--spring.main.banner-mode=off"));
        properties.forEach((k, v) -> command.add("--" + k + "=" + v));
        ProcessBuilder builder = new ProcessBuilder(command)
                .redirectErrorStream(true)
                .redirectOutput(ProcessBuilder.Redirect.appendTo(log.toFile()));
        builder.environment().put("CLASSPATH", System.getProperty("java.class.path"));
        try {
            process = builder.start();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(100)).until(() -> {
            if (!process.isAlive()) {
                throw new IllegalStateException("engine exited with " + process.exitValue() + "; see " + log);
            }
            return isReady();
        });
        return Duration.ofNanos(System.nanoTime() - begin);
    }

    /** Hard kill, no shutdown hooks, no draining. Returns once the process is gone. */
    void kill() {
        Process p = process;
        if (p == null) {
            return;
        }
        p.destroyForcibly();
        try {
            p.waitFor(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public void close() {
        kill();
    }

    private boolean isReady() {
        try {
            HttpResponse<Void> response = HTTP.send(HttpRequest.newBuilder(
                            URI.create("http://localhost:" + httpPort + "/actuator/health/readiness"))
                    .timeout(Duration.ofSeconds(1)).build(), HttpResponse.BodyHandlers.discarding());
            return response.statusCode() == 200;
        } catch (IOException e) {
            return false; // not listening yet
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    /**
     * A free port <em>outside</em> the OS ephemeral range (Windows 49152+, Linux 32768+). {@code new ServerSocket(0)}
     * returns an ephemeral port, which is free only until the next outgoing connection: the port is released
     * before the child process binds it, and on Windows ephemeral ports are handed out sequentially, so a
     * Postgres or HTTP client socket opened in between can take it ("Port … was already in use"). Outgoing
     * sockets never use ports below the ephemeral range, so only another listener could collide here.
     */
    private static int freePort() {
        for (int i = 0; i < 100; i++) {
            int candidate = 20_000 + java.util.concurrent.ThreadLocalRandom.current().nextInt(10_000);
            try (ServerSocket socket = new ServerSocket(candidate)) {
                return socket.getLocalPort();
            } catch (IOException taken) {
                // try another
            }
        }
        throw new UncheckedIOException(new IOException("no free port in 20000-29999"));
    }
}
