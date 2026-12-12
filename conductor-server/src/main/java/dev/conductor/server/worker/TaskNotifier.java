package dev.conductor.server.worker;

import dev.conductor.server.persistence.TaskRow.TaskKind;
import java.time.Duration;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/**
 * Wakes long-polling workers on this engine node when new work is committed to their queue.
 *
 * <p>Without it, a waiting poll only notices new work at its next periodic re-check, adding up to a full
 * re-check interval of latency to every step of every workflow. With it, dispatch is near-instant.
 *
 * <p>Two subtleties:
 * <ul>
 *   <li><b>Signal after commit, never before.</b> A poller woken before the inserting transaction commits
 *       would query, see nothing (the row isn't visible yet), and go back to sleep: a lost wake-up.
 *   <li><b>Version counter.</b> A poller reads the version before checking the DB and only waits if it is
 *       unchanged, so a signal that lands between "DB said empty" and "start waiting" is not missed.
 *   <li><b>One wake-up per task, not a herd.</b> {@link #notifyNow} wakes one waiting poll. Waking all of them
 *       turned every task into a lease query per idle poll, nearly all empty, competing for the connection
 *       pool (measured in docs/benchmarks.md, M9). A poll that leases a task wakes the next one (see
 *       {@code WorkerTaskService.longPoll}), which covers bursts and NOTIFYs that Postgres collapsed.
 * </ul>
 * Signals are node-local. Work committed through other nodes arrives via Postgres LISTEN/NOTIFY
 * ({@link TaskWakeupListener} calls {@link #notifyNow}); the periodic re-check covers any NOTIFY that is
 * missed, e.g. while the listener reconnects.
 *
 * <p>Uses ReentrantLock/Condition, not synchronized/wait: on JDK 21 a virtual thread blocked inside
 * synchronized pins its carrier thread.
 */
@Component
public class TaskNotifier {

    private final ConcurrentHashMap<String, QueueSignal> signals = new ConcurrentHashMap<>();
    private volatile boolean shuttingDown;

    private static final class QueueSignal {
        final ReentrantLock lock = new ReentrantLock();
        final Condition changed = lock.newCondition();
        long version;
    }

    private QueueSignal signal(TaskKind kind, String queue) {
        return signals.computeIfAbsent(kind + "/" + queue, k -> new QueueSignal());
    }

    /** Signals waiters once the current transaction commits (immediately if there is none). */
    public void notifyAfterCommit(TaskKind kind, String queue) {
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    notifyNow(kind, queue);
                }
            });
        } else {
            notifyNow(kind, queue);
        }
    }

    public long version(TaskKind kind, String queue) {
        QueueSignal s = signal(kind, queue);
        s.lock.lock();
        try {
            return s.version;
        } finally {
            s.lock.unlock();
        }
    }

    /** Waits until the queue's version moves past {@code seenVersion}, the timeout passes, or shutdown. */
    public void awaitChange(TaskKind kind, String queue, long seenVersion, Duration timeout)
            throws InterruptedException {
        QueueSignal s = signal(kind, queue);
        long remaining = timeout.toNanos();
        s.lock.lock();
        try {
            while (s.version == seenVersion && remaining > 0 && !shuttingDown) {
                remaining = s.changed.awaitNanos(remaining);
            }
        } finally {
            s.lock.unlock();
        }
    }

    /** Polls currently parked on this queue. For tests. */
    int waiting(TaskKind kind, String queue) {
        QueueSignal s = signal(kind, queue);
        s.lock.lock();
        try {
            return s.lock.getWaitQueueLength(s.changed);
        } finally {
            s.lock.unlock();
        }
    }

    /** Releases every waiting poll so graceful shutdown isn't held up by 30-second long polls. */
    public void shutdown() {
        shuttingDown = true;
        signals.values().forEach(s -> wake(s, true));
    }

    public boolean isShuttingDown() {
        return shuttingDown;
    }

    /** Signals waiters right away. For work already committed, e.g. announced by another node. */
    public void notifyNow(TaskKind kind, String queue) {
        wake(signal(kind, queue), false);
    }

    /** Wakes every waiting poll to re-check, e.g. after a gap in which cross-node wake-ups may have been lost. */
    public void wakeAll() {
        signals.values().forEach(s -> wake(s, true));
    }

    private void wake(QueueSignal s, boolean all) {
        s.lock.lock();
        try {
            s.version++;
            if (all) {
                s.changed.signalAll();
            } else {
                s.changed.signal();
            }
        } finally {
            s.lock.unlock();
        }
    }
}
