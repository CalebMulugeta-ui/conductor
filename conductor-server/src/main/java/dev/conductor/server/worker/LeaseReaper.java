package dev.conductor.server.worker;

import dev.conductor.server.config.ConductorProperties;
import dev.conductor.server.persistence.TaskRepository;
import dev.conductor.server.scan.BackgroundScanner;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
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
public class LeaseReaper extends BackgroundScanner {

    private static final Logger log = LoggerFactory.getLogger(LeaseReaper.class);

    private final TaskRepository tasks;
    private final WorkerTaskService service;
    private final ConductorProperties properties;

    public LeaseReaper(TaskRepository tasks, WorkerTaskService service, ConductorProperties properties) {
        super("lease-reaper", properties.reaper().interval());
        this.tasks = tasks;
        this.service = service;
        this.properties = properties;
    }

    @Override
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
}
