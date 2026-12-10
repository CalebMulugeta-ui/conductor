package dev.conductor.server.grpc;

import dev.conductor.server.config.ConductorProperties;
import dev.conductor.server.worker.TaskNotifier;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

/**
 * Runs the worker gRPC server inside the Spring lifecycle: started after the context is ready, stopped
 * gracefully before the DataSource closes.
 *
 * <p>Each call runs on its own virtual thread, so thousands of blocked long polls cost kilobytes each
 * instead of a platform thread each. Plain grpc-java instead of a starter library: about 50 lines, and no
 * hidden behavior to explain.
 */
@Component
public class GrpcServer implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(GrpcServer.class);

    private final WorkerGrpcService workerService;
    private final TaskNotifier notifier;
    private final ConductorProperties properties;
    private ExecutorService executor;
    private Server server;

    public GrpcServer(WorkerGrpcService workerService, TaskNotifier notifier, ConductorProperties properties) {
        this.workerService = workerService;
        this.notifier = notifier;
        this.properties = properties;
    }

    @Override
    public void start() {
        executor = Executors.newVirtualThreadPerTaskExecutor();
        try {
            server = ServerBuilder.forPort(properties.grpc().port())
                    .executor(executor)
                    .addService(workerService)
                    .build()
                    .start();
        } catch (IOException e) {
            throw new UncheckedIOException("failed to start gRPC server", e);
        }
        log.info("Worker gRPC server listening on port {}", server.getPort());
    }

    /**
     * Graceful shutdown: refuse new calls, release waiting long polls (they return empty and the worker
     * re-polls another node), give in-flight calls a grace period, then force-close.
     */
    @Override
    public void stop() {
        if (server == null) {
            return;
        }
        notifier.shutdown();
        server.shutdown();
        try {
            long graceMs = properties.grpc().shutdownGracePeriod().toMillis();
            if (!server.awaitTermination(graceMs, TimeUnit.MILLISECONDS)) {
                server.shutdownNow();
            }
        } catch (InterruptedException e) {
            server.shutdownNow();
            Thread.currentThread().interrupt();
        }
        executor.shutdown();
    }

    @Override
    public boolean isRunning() {
        return server != null && !server.isShutdown();
    }

    /** The actual port (useful when configured as 0 in tests). */
    public int port() {
        return server.getPort();
    }
}
