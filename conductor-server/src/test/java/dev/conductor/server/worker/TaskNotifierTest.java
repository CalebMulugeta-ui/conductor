package dev.conductor.server.worker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.conductor.server.persistence.TaskRow.TaskKind;
import java.time.Duration;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * One new task should wake one waiting poll, not all of them. Waking every idle poll for every task (a
 * "thundering herd") turns each task into one lease query per idle poller, nearly all of them empty, and
 * under load those queries fill the connection pool that real transitions need (docs/benchmarks.md, M9).
 */
class TaskNotifierTest {

    private static final String QUEUE = "q";
    private final TaskNotifier notifier = new TaskNotifier();
    private final ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor();
    private final AtomicInteger woken = new AtomicInteger();

    @AfterEach
    void tearDown() {
        notifier.shutdown(); // releases anything still parked
        threads.close();
    }

    @Test
    void eachNotificationWakesOneWaitingPoll() {
        parkWaiters(3);

        notifier.notifyNow(TaskKind.ACTIVITY, QUEUE);

        // Exactly one returns, and the other two stay parked.
        await().during(Duration.ofMillis(300)).atMost(Duration.ofSeconds(2)).until(() -> woken.get() == 1);
        assertThat(notifier.waiting(TaskKind.ACTIVITY, QUEUE)).isEqualTo(2);

        notifier.notifyNow(TaskKind.ACTIVITY, QUEUE);
        notifier.notifyNow(TaskKind.ACTIVITY, QUEUE);
        await().atMost(Duration.ofSeconds(2)).until(() -> woken.get() == 3);
    }

    @Test
    void wakeAllStillWakesEveryWaitingPoll() {
        parkWaiters(3);

        notifier.wakeAll(); // after a gap in cross-node notifications, everyone must re-check

        await().atMost(Duration.ofSeconds(2)).until(() -> woken.get() == 3);
    }

    @Test
    void aNotificationForAnotherQueueWakesNobody() {
        parkWaiters(2);

        notifier.notifyNow(TaskKind.ACTIVITY, "other");
        notifier.notifyNow(TaskKind.WORKFLOW, QUEUE);

        await().during(Duration.ofMillis(300)).atMost(Duration.ofSeconds(2)).until(() -> woken.get() == 0);
    }

    /** Starts {@code n} polls waiting on the activity queue and returns once all of them are parked. */
    private void parkWaiters(int n) {
        for (int i = 0; i < n; i++) {
            threads.submit(() -> {
                long version = notifier.version(TaskKind.ACTIVITY, QUEUE);
                notifier.awaitChange(TaskKind.ACTIVITY, QUEUE, version, Duration.ofSeconds(30));
                woken.incrementAndGet();
                return null;
            });
        }
        await().atMost(Duration.ofSeconds(2)).until(() -> notifier.waiting(TaskKind.ACTIVITY, QUEUE) == n);
    }
}
