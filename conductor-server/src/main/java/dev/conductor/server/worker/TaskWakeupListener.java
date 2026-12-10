package dev.conductor.server.worker;

import dev.conductor.server.persistence.TaskRepository;
import dev.conductor.server.persistence.TaskRow.TaskKind;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import org.postgresql.PGConnection;
import org.postgresql.PGNotification;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.jdbc.JdbcConnectionDetails;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

/**
 * Wakes this node's long-polls when <em>another</em> node commits new work (SPEC §5.2). Every node's
 * transitions {@code NOTIFY} on {@link TaskRepository#WAKEUP_CHANNEL}; this listener {@code LISTEN}s and
 * forwards each message to the local {@link TaskNotifier}.
 *
 * <p>It holds one dedicated connection outside the pool: LISTEN belongs to a database session, and a pooled
 * connection is lent to other code between uses.
 *
 * <p>NOTIFY is fire-and-forget: messages sent while the listener is disconnected are gone. So after every
 * (re)connect it wakes all local polls once to re-check, and polls keep their periodic re-check as a
 * backstop. A lost wake-up costs latency (one re-check interval), never correctness.
 */
@Component
@ConditionalOnProperty(prefix = "conductor.poll", name = "listen-notify", havingValue = "true", matchIfMissing = true)
public class TaskWakeupListener implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(TaskWakeupListener.class);
    private static final int RECEIVE_TIMEOUT_MS = 500; // how often the loop checks it should stop

    private final JdbcConnectionDetails db;
    private final TaskNotifier notifier;
    private volatile boolean running;
    private Thread thread;

    public TaskWakeupListener(JdbcConnectionDetails db, TaskNotifier notifier) {
        this.db = db;
        this.notifier = notifier;
    }

    @Override
    public void start() {
        running = true;
        thread = Thread.ofPlatform().name("task-wakeup-listener").daemon().start(this::listenUntilStopped);
    }

    private void listenUntilStopped() {
        while (running) {
            try (Connection connection = DriverManager.getConnection(db.getJdbcUrl(), db.getUsername(), db.getPassword())) {
                try (Statement listen = connection.createStatement()) {
                    listen.execute("LISTEN " + TaskRepository.WAKEUP_CHANNEL);
                }
                notifier.wakeAll(); // anything announced while we weren't listening
                PGConnection pg = connection.unwrap(PGConnection.class);
                while (running) {
                    PGNotification[] received = pg.getNotifications(RECEIVE_TIMEOUT_MS);
                    if (received != null) {
                        for (PGNotification notification : received) {
                            dispatch(notification.getParameter());
                        }
                    }
                }
            } catch (SQLException e) {
                if (running) {
                    log.warn("Lost the LISTEN connection; polls fall back to periodic re-checks until it is back", e);
                    pause();
                }
            }
        }
    }

    private void dispatch(String payload) {
        int slash = payload.indexOf('/');
        if (slash < 0) {
            return;
        }
        try {
            notifier.notifyNow(TaskKind.valueOf(payload.substring(0, slash)), payload.substring(slash + 1));
        } catch (IllegalArgumentException unknownKind) {
            log.debug("Ignoring wake-up {}", payload);
        }
    }

    private void pause() {
        try {
            Thread.sleep(1_000); // reconnect backoff; polls keep working meanwhile
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public void stop() {
        running = false;
        if (thread != null) {
            thread.interrupt();
            try {
                thread.join(2 * RECEIVE_TIMEOUT_MS + 1_000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }
}
