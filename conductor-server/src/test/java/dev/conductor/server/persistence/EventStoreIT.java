package dev.conductor.server.persistence;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.conductor.core.history.HistoryEvent;
import dev.conductor.core.history.RecordedEvent;
import dev.conductor.core.history.WorkflowExecutionStarted;
import dev.conductor.core.history.WorkflowTaskCompleted;
import dev.conductor.core.history.WorkflowTaskScheduled;
import dev.conductor.core.history.WorkflowTaskStarted;
import dev.conductor.core.state.IllegalTransitionException;
import dev.conductor.core.state.WorkflowState;
import dev.conductor.core.state.WorkflowTaskState;
import dev.conductor.server.PostgresTestcontainer;
import dev.conductor.server.workflow.WorkflowNotFoundException;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.LongStream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.IllegalTransactionStateException;
import org.springframework.transaction.support.TransactionTemplate;

@SpringBootTest
@Import(PostgresTestcontainer.class)
class EventStoreIT {

    @Autowired
    EventStore eventStore;

    @Autowired
    WorkflowExecutionRepository executions;

    @Autowired
    TransactionTemplate tx;

    @Autowired
    JdbcClient jdbc;

    String workflowId;

    @BeforeEach
    void createWorkflow() {
        workflowId = "wf-" + UUID.randomUUID();
        tx.executeWithoutResult(status -> {
            WorkflowExecutionStarted started = new WorkflowExecutionStarted("Research", "research", null);
            executions.insertIfAbsent(workflowId, started);
            eventStore.append(workflowId, WorkflowState.empty(), List.of(started));
        });
    }

    @Test
    void appendAssignsContiguousSeqsAndHistoryReadsBackInOrder() {
        eventStore.transition(workflowId, state -> List.of(new WorkflowTaskScheduled()));
        eventStore.transition(workflowId, state -> List.of(new WorkflowTaskStarted(2, "worker-1")));

        List<RecordedEvent> history = eventStore.readHistory(workflowId);

        assertThat(history).extracting(RecordedEvent::seq).containsExactly(1L, 2L, 3L);
        assertThat(history).extracting(e -> e.event().eventType())
                .containsExactly("WorkflowExecutionStarted", "WorkflowTaskScheduled", "WorkflowTaskStarted");
        assertThat(history.get(2).event()).isEqualTo(new WorkflowTaskStarted(2, "worker-1"));
    }

    @Test
    void transitionSeesCurrentStateAndReturnsIt() {
        EventStore.TransitionResult result =
                eventStore.transition(workflowId, state -> {
                    assertThat(state.lastSeq()).isEqualTo(1);
                    return List.of(new WorkflowTaskScheduled());
                });

        assertThat(result.newEvents()).extracting(RecordedEvent::seq).containsExactly(2L);
        assertThat(result.state().workflowTask()).contains(new WorkflowTaskState(2, null));
    }

    @Test
    void executionProjectionIsUpdatedInTheSameTransaction() {
        eventStore.transition(workflowId, state -> List.of(new WorkflowTaskScheduled()));

        var row = jdbc.sql("SELECT next_event_seq, workflow_task_open FROM workflow_executions WHERE workflow_id = ?")
                .param(workflowId)
                .query((rs, n) -> List.of(rs.getLong(1), rs.getBoolean(2)))
                .single();

        assertThat(row).containsExactly(3L, true);
    }

    @Test
    void illegalEventIsRejectedAndNothingIsAppended() {
        assertThatThrownBy(() -> eventStore.transition(workflowId,
                state -> List.of(new WorkflowTaskScheduled(), new WorkflowTaskScheduled())))
                .isInstanceOf(IllegalTransitionException.class);

        // The first (legal) event of the batch was rolled back together with the illegal one.
        assertThat(eventStore.readHistory(workflowId)).hasSize(1);
    }

    @Test
    void databaseRejectsADuplicateSeqEvenIfApplicationChecksAreBypassed() {
        assertThatThrownBy(() -> jdbc.sql("""
                        INSERT INTO workflow_events (workflow_id, seq, event_type, attributes, created_at)
                        VALUES (?, 1, 'WorkflowTaskScheduled', '{}', now())
                        """)
                .param(workflowId)
                .update())
                .isInstanceOf(DuplicateKeyException.class);
    }

    @Test
    void appendRefusesToRunOutsideATransaction() {
        // append() assumes the caller holds the row lock; it must never auto-commit event by event.
        assertThatThrownBy(() -> eventStore.append(workflowId, WorkflowState.empty(), List.of()))
                .isInstanceOf(IllegalTransactionStateException.class);
    }

    @Test
    void transitionOnUnknownWorkflowFails() {
        assertThatThrownBy(() -> eventStore.transition("missing-" + UUID.randomUUID(), state -> List.of()))
                .isInstanceOf(WorkflowNotFoundException.class);
    }

    @Test
    void wellFormedWorkflowTaskIsCreatedForEachScheduledEvent() {
        eventStore.transition(workflowId, state -> List.of(new WorkflowTaskScheduled()));

        var task = jdbc.sql("""
                        SELECT kind, status, task_queue, scheduled_event_seq, attempt
                        FROM tasks WHERE workflow_id = ?
                        """)
                .param(workflowId)
                .query((rs, n) -> List.of(rs.getString(1), rs.getString(2), rs.getString(3),
                        rs.getLong(4), rs.getInt(5)))
                .single();

        assertThat(task).containsExactly("WORKFLOW", "PENDING", "research", 2L, 1);
    }

    /**
     * Many threads race to transition the same workflow. Each reads state, decides the next legal event
     * and appends it. Without the row lock, two threads would read the same lastSeq and collide (one
     * would fail with a duplicate key or an illegal transition). With it, transitions are serialized:
     * every one succeeds and the history is contiguous and valid.
     */
    @Test
    void concurrentTransitionsOnOneWorkflowAreSerialized() throws Exception {
        int transitions = 40;
        List<Callable<EventStore.TransitionResult>> calls = new ArrayList<>();
        for (int i = 0; i < transitions; i++) {
            calls.add(() -> eventStore.transition(workflowId, EventStoreIT::nextWorkflowTaskStep));
        }

        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            for (Future<EventStore.TransitionResult> f : pool.invokeAll(calls)) {
                f.get(); // rethrows if any transition failed
            }
        }

        List<RecordedEvent> history = eventStore.readHistory(workflowId);
        assertThat(history).extracting(RecordedEvent::seq)
                .containsExactlyElementsOf(LongStream.rangeClosed(1, transitions + 1).boxed().toList());
        WorkflowState.replay(history); // throws if the interleaving produced an illegal history
    }

    /** Cycles a workflow task: none -> scheduled -> started -> completed -> none ... */
    private static List<HistoryEvent> nextWorkflowTaskStep(WorkflowState state) {
        return state.workflowTask()
                .<List<HistoryEvent>>map(task -> task.isStarted()
                        ? List.of(new WorkflowTaskCompleted(task.scheduledSeq(), task.startedSeq()))
                        : List.of(new WorkflowTaskStarted(task.scheduledSeq(), "worker")))
                .orElseGet(() -> List.of(new WorkflowTaskScheduled()));
    }
}
