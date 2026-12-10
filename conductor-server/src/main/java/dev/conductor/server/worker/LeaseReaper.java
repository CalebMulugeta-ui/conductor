package dev.conductor.server.worker;

import dev.conductor.server.config.ConductorProperties;
import dev.conductor.server.persistence.TaskRepository;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

/**
 * Detects dead workers: every interval, finds expired leases and overdue pending activities, and times
 * them out (retry or final timeout event). Each task is handled in its own transaction, so one bad row
 * can't block the rest.
 *
 * <p>Safe to run on every engine node at once: candidates are re-checked under the workflow lock with the
 * lease token, so if two nodes pick the same task, the second finds nothing to do.
 */
@Component
public class LeaseReaper implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(LeaseReaper.class);

    private final TaskRepository tasks;
    private final WorkerTaskService service;
    private final ConductorProperties properties;
    private ScheduledExecutorService scheduler;

    public LeaseReaper(TaskRepository tasks, WorkerTaskService service, ConductorProperties properties) {
        this.tasks = tasks;
        this.service = service;
        this.properties = properties;
    }

    public void runOnce() {
        int batch = properties.reaper().batchSize();
        for (TaskRepository.ExpiredLease expired : tasks.findExpiredLeases(batch)) {
            try {
                service.timeOutExpiredLease(expired);
            } catch (RuntimeException e) {
                log.warn("Failed to time out task {} of {}", expired.taskId(), expired.workflowId(), e);
            }
        }
        for (TaskRepository.OverdueTask overdue : tasks.findPendingPastScheduleToClose(batch)) {
            try {
                service.timeOutOverduePendingTask(overdue);
            } catch (RuntimeException e) {
                log.warn("Failed to time out overdue task {} of {}", overdue.taskId(), overdue.workflowId(), e);
            }
        }
    }

    @Override
    public void start() {
        long intervalMs = properties.reaper().interval().toMillis();
        scheduler = Executors.newSingleThreadScheduledExecutor(Thread.ofPlatform().name("lease-reaper").daemon().factory());
        scheduler.scheduleWithFixedDelay(this::runSafely, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
    }

    private void runSafely() {
        try {
            runOnce();
        } catch (RuntimeException e) {
            // Never let an exception kill the scheduled task (that would silently stop all timeouts).
            log.warn("Lease reaper pass failed", e);
        }
    }

    @Override
    public void stop() {
        if (scheduler != null) {
            scheduler.shutdownNow();
            try {
                scheduler.awaitTermination(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    @Override
    public boolean isRunning() {
        return scheduler != null && !scheduler.isShutdown();
    }
}
