package dev.conductor.server.workflow;

import dev.conductor.core.Payload;
import dev.conductor.core.decide.WorkflowDecisions;
import dev.conductor.core.history.RecordedEvent;
import dev.conductor.core.history.WorkflowExecutionStarted;
import dev.conductor.core.history.WorkflowTaskScheduled;
import dev.conductor.core.state.WorkflowState;
import dev.conductor.server.observability.WorkflowTracing;
import dev.conductor.server.persistence.EventStore;
import dev.conductor.server.persistence.WorkflowExecutionRepository;
import java.util.List;
import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/** Public operations on workflows (used by the REST API). */
@Service
public class WorkflowService {

    private final WorkflowExecutionRepository executions;
    private final EventStore eventStore;
    private final WorkflowTracing tracing;

    public WorkflowService(WorkflowExecutionRepository executions, EventStore eventStore, WorkflowTracing tracing) {
        this.executions = executions;
        this.eventStore = eventStore;
        this.tracing = tracing;
    }

    /**
     * Starts a workflow: execution row + [WorkflowExecutionStarted, WorkflowTaskScheduled] + a pending
     * workflow task, all in one transaction. Idempotent on workflowId.
     *
     * <p>Runs in a {@code start <type>} span whose context is recorded in the started event: the whole
     * workflow joins that trace (SPEC §8). A duplicate start keeps the original trace.
     */
    @Transactional
    public StartResult start(StartWorkflowRequest request) {
        String workflowId = request.workflowId() != null ? request.workflowId() : UUID.randomUUID().toString();
        return tracing.inStartSpan(workflowId, request.workflowType(), traceContext -> start(workflowId, request,
                new WorkflowExecutionStarted(request.workflowType(), request.taskQueue(), request.input(), traceContext)));
    }

    private StartResult start(String workflowId, StartWorkflowRequest request, WorkflowExecutionStarted started) {
        if (executions.insertIfAbsent(workflowId, started)) {
            // Our INSERT holds the new row's lock until commit, so append() runs with the lock held.
            eventStore.append(workflowId, WorkflowState.empty(), List.of(started, new WorkflowTaskScheduled()));
            return new StartResult(get(workflowId), true);
        }

        WorkflowExecution existing = get(workflowId);
        boolean sameWorkflow = existing.workflowType().equals(request.workflowType())
                && existing.taskQueue().equals(request.taskQueue());
        if (!sameWorkflow) {
            throw new WorkflowIdConflictException(workflowId, existing.workflowType());
        }
        return new StartResult(existing, false);
    }

    /**
     * Delivers a signal (SPEC §6.8): appends SignalReceived and wakes the workflow, in one transition.
     *
     * @param requestId optional client idempotency key; a retry with the same key records nothing
     * @return true if the signal was recorded, false if it was a duplicate of an earlier request
     * @throws dev.conductor.core.decide.WorkflowClosedException if the workflow has already closed
     */
    public boolean signal(String workflowId, String signalName, Payload payload, String requestId) {
        return !eventStore.transition(workflowId,
                state -> WorkflowDecisions.signal(state, signalName, payload, requestId)).newEvents().isEmpty();
    }

    @Transactional(readOnly = true)
    public WorkflowExecution get(String workflowId) {
        return executions.find(workflowId).orElseThrow(() -> new WorkflowNotFoundException(workflowId));
    }

    @Transactional(readOnly = true)
    public List<RecordedEvent> history(String workflowId) {
        if (!executions.exists(workflowId)) {
            throw new WorkflowNotFoundException(workflowId);
        }
        return eventStore.readHistory(workflowId);
    }
}
