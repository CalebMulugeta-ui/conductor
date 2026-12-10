package dev.conductor.server.workflow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.conductor.core.Payload;
import dev.conductor.core.WorkflowStatus;
import dev.conductor.core.history.RecordedEvent;
import dev.conductor.server.PostgresTestcontainer;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;

@SpringBootTest
@Import(PostgresTestcontainer.class)
class WorkflowServiceIT {

    @Autowired
    WorkflowService service;

    @Autowired
    JdbcClient jdbc;

    private static String newId() {
        return "wf-" + UUID.randomUUID();
    }

    private static StartWorkflowRequest request(String id) {
        return new StartWorkflowRequest(id, "ResearchWorkflow", "research", new Payload("{\"topic\":\"agents\"}"));
    }

    @Test
    void startCreatesRunningExecutionWithInitialEventsAndAPendingWorkflowTask() {
        String id = newId();

        StartResult result = service.start(request(id));

        assertThat(result.created()).isTrue();
        WorkflowExecution execution = result.execution();
        assertThat(execution.workflowId()).isEqualTo(id);
        assertThat(execution.status()).isEqualTo(WorkflowStatus.RUNNING);
        assertThat(execution.workflowType()).isEqualTo("ResearchWorkflow");
        assertThat(execution.input().json()).contains("agents");
        assertThat(execution.createdAt()).isNotNull();
        assertThat(execution.closedAt()).isNull();

        assertThat(service.history(id)).extracting(e -> e.event().eventType())
                .containsExactly("WorkflowExecutionStarted", "WorkflowTaskScheduled");
        assertThat(pendingWorkflowTasks(id)).isEqualTo(1);
    }

    /**
     * This context runs no outbox relay (the default), yet its events still go into the outbox. If the write
     * depended on a per-node setting, a node configured differently (say, an old pod during a rolling deploy
     * that enables the outbox) would commit events that are silently never published. The setting only
     * decides whether a node runs the relay.
     */
    @Test
    void eventsAreWrittenToTheOutboxEvenOnANodeThatRunsNoRelay() {
        String id = newId();

        service.start(request(id));

        assertThat(jdbc.sql("SELECT seq FROM event_outbox WHERE workflow_id = ? ORDER BY id")
                .param(id).query(Long.class).list()).containsExactly(1L, 2L);
    }

    @Test
    void startGeneratesAnIdWhenNoneIsGiven() {
        StartResult result = service.start(request(null));

        assertThat(result.execution().workflowId()).isNotBlank();
        assertThat(service.get(result.execution().workflowId()).status()).isEqualTo(WorkflowStatus.RUNNING);
    }

    @Test
    void startIsIdempotentOnWorkflowId() {
        String id = newId();
        service.start(request(id));

        StartResult second = service.start(request(id));

        assertThat(second.created()).isFalse();
        assertThat(second.execution().workflowId()).isEqualTo(id);
        assertThat(service.history(id)).hasSize(2);   // no duplicate events
        assertThat(pendingWorkflowTasks(id)).isEqualTo(1);
    }

    @Test
    void reusingAWorkflowIdForADifferentWorkflowTypeIsAConflict() {
        String id = newId();
        service.start(request(id));

        assertThatThrownBy(() -> service.start(new StartWorkflowRequest(id, "OtherWorkflow", "research", null)))
                .isInstanceOf(WorkflowIdConflictException.class);
    }

    @Test
    void concurrentStartsWithTheSameIdCreateExactlyOneExecution() throws Exception {
        String id = newId();
        List<Callable<StartResult>> calls = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            calls.add(() -> service.start(request(id)));
        }

        List<StartResult> results = new ArrayList<>();
        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            for (Future<StartResult> f : pool.invokeAll(calls)) {
                results.add(f.get());
            }
        }

        assertThat(results).filteredOn(StartResult::created).hasSize(1);
        assertThat(service.history(id)).extracting(RecordedEvent::seq).containsExactly(1L, 2L);
        assertThat(pendingWorkflowTasks(id)).isEqualTo(1);
    }

    @Test
    void getAndHistoryOfUnknownWorkflowThrowNotFound() {
        assertThatThrownBy(() -> service.get("nope-" + UUID.randomUUID()))
                .isInstanceOf(WorkflowNotFoundException.class);
        assertThatThrownBy(() -> service.history("nope-" + UUID.randomUUID()))
                .isInstanceOf(WorkflowNotFoundException.class);
    }

    private int pendingWorkflowTasks(String id) {
        return jdbc.sql("SELECT count(*) FROM tasks WHERE workflow_id = ? AND kind = 'WORKFLOW' AND status = 'PENDING'")
                .param(id).query(Integer.class).single();
    }
}
