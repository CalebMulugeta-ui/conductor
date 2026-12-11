package dev.conductor.server.workflow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;

import dev.conductor.server.PostgresTestcontainer;
import dev.conductor.server.persistence.TaskRepository;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

/**
 * Starting a workflow writes three things: the execution row, the initial events, and a workflow task.
 * If the process crashed (or a statement failed) after the events but before the task, we'd have a
 * workflow that is RUNNING but that no worker will ever pick up: stuck forever. This test makes the
 * last write fail and proves the earlier writes are rolled back with it.
 */
@SpringBootTest
@Import(PostgresTestcontainer.class)
class WorkflowStartAtomicityIT {

    @MockitoSpyBean
    TaskRepository tasks;

    @Autowired
    WorkflowService service;

    @Autowired
    JdbcClient jdbc;

    @Test
    void failureWhileCreatingTheTaskRollsBackTheWholeStart() {
        doThrow(new RuntimeException("simulated crash"))
                .when(tasks).insertWorkflowTask(anyString(), anyString(), anyLong(), any(Instant.class), anyMap());
        String id = "wf-" + UUID.randomUUID();

        assertThatThrownBy(() -> service.start(
                new StartWorkflowRequest(id, "ResearchWorkflow", "research", null)))
                .hasMessageContaining("simulated crash");

        assertThat(count("SELECT count(*) FROM workflow_executions WHERE workflow_id = ?", id)).isZero();
        assertThat(count("SELECT count(*) FROM workflow_events WHERE workflow_id = ?", id)).isZero();
        assertThat(count("SELECT count(*) FROM tasks WHERE workflow_id = ?", id)).isZero();
    }

    private int count(String sql, String id) {
        return jdbc.sql(sql).param(id).query(Integer.class).single();
    }
}
