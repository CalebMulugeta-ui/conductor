package dev.conductor.server.api;

import static org.hamcrest.Matchers.endsWith;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import dev.conductor.core.Payload;
import dev.conductor.core.WorkflowStatus;
import dev.conductor.core.history.RecordedEvent;
import dev.conductor.core.history.WorkflowExecutionStarted;
import dev.conductor.core.history.WorkflowTaskScheduled;
import dev.conductor.server.json.ConductorJacksonModule;
import dev.conductor.server.workflow.StartResult;
import dev.conductor.server.workflow.WorkflowExecution;
import dev.conductor.server.workflow.WorkflowIdConflictException;
import dev.conductor.server.workflow.WorkflowNotFoundException;
import dev.conductor.server.workflow.WorkflowService;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

/** HTTP contract of the workflow API: status codes, validation, error format, JSON shape. */
@WebMvcTest(WorkflowController.class)
@Import(ConductorJacksonModule.class)
class WorkflowControllerTest {

    private static final Instant T0 = Instant.parse("2026-12-09T12:00:00Z");

    @Autowired
    MockMvc mvc;

    @MockitoBean
    WorkflowService service;

    private static WorkflowExecution running(String id) {
        return new WorkflowExecution(id, "ResearchWorkflow", "research", WorkflowStatus.RUNNING,
                new Payload("{\"topic\":\"agents\"}"), null, null, T0, T0, null);
    }

    @Test
    void startReturns201WithLocationAndBody() throws Exception {
        when(service.start(any())).thenReturn(new StartResult(running("wf-1"), true));

        mvc.perform(post("/api/v1/workflows").contentType(MediaType.APPLICATION_JSON).content("""
                        {"workflowId":"wf-1","workflowType":"ResearchWorkflow","taskQueue":"research",
                         "input":{"topic":"agents"}}
                        """))
                .andExpect(status().isCreated())
                .andExpect(header().string("Location", endsWith("/api/v1/workflows/wf-1")))
                .andExpect(jsonPath("$.workflowId").value("wf-1"))
                .andExpect(jsonPath("$.status").value("RUNNING"))
                .andExpect(jsonPath("$.input.topic").value("agents"))
                .andExpect(jsonPath("$.createdAt").value("2026-12-09T12:00:00Z"));
    }

    @Test
    void startOfAnExistingWorkflowReturns200() throws Exception {
        when(service.start(any())).thenReturn(new StartResult(running("wf-1"), false));

        mvc.perform(post("/api/v1/workflows").contentType(MediaType.APPLICATION_JSON).content("""
                        {"workflowId":"wf-1","workflowType":"ResearchWorkflow","taskQueue":"research"}
                        """))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.workflowId").value("wf-1"));
    }

    @Test
    void startWithMissingWorkflowTypeIs400ProblemDetail() throws Exception {
        mvc.perform(post("/api/v1/workflows").contentType(MediaType.APPLICATION_JSON).content("""
                        {"taskQueue":"research"}
                        """))
                .andExpect(status().isBadRequest())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.errors.workflowType").exists())
                .andExpect(jsonPath("$.errors.taskQueue").doesNotExist());
        verifyNoInteractions(service);
    }

    @Test
    void startWithOverlongWorkflowIdIs400() throws Exception {
        String longId = "x".repeat(256);
        mvc.perform(post("/api/v1/workflows").contentType(MediaType.APPLICATION_JSON).content("""
                        {"workflowId":"%s","workflowType":"T","taskQueue":"q"}
                        """.formatted(longId)))
                .andExpect(status().isBadRequest());
        verifyNoInteractions(service);
    }

    @Test
    void malformedJsonIs400() throws Exception {
        mvc.perform(post("/api/v1/workflows").contentType(MediaType.APPLICATION_JSON).content("{not json"))
                .andExpect(status().isBadRequest())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON));
    }

    @Test
    void conflictingStartIs409ProblemDetail() throws Exception {
        when(service.start(any())).thenThrow(new WorkflowIdConflictException("wf-1", "OtherWorkflow"));

        mvc.perform(post("/api/v1/workflows").contentType(MediaType.APPLICATION_JSON).content("""
                        {"workflowId":"wf-1","workflowType":"ResearchWorkflow","taskQueue":"research"}
                        """))
                .andExpect(status().isConflict())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.title").value("Workflow ID conflict"));
    }

    @Test
    void getReturnsExecution() throws Exception {
        when(service.get("wf-1")).thenReturn(running("wf-1"));

        mvc.perform(get("/api/v1/workflows/wf-1"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.workflowType").value("ResearchWorkflow"))
                .andExpect(jsonPath("$.result").doesNotExist());
    }

    @Test
    void getOfUnknownWorkflowIs404ProblemDetail() throws Exception {
        when(service.get("nope")).thenThrow(new WorkflowNotFoundException("nope"));

        mvc.perform(get("/api/v1/workflows/nope"))
                .andExpect(status().isNotFound())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.title").value("Workflow not found"))
                .andExpect(jsonPath("$.detail").value("No workflow with id 'nope'"));
    }

    @Test
    void historyListsEventsWithTypedAttributes() throws Exception {
        when(service.history("wf-1")).thenReturn(List.of(
                new RecordedEvent(1, T0, new WorkflowExecutionStarted("ResearchWorkflow", "research",
                        new Payload("{\"topic\":\"agents\"}"))),
                new RecordedEvent(2, T0, new WorkflowTaskScheduled())));

        mvc.perform(get("/api/v1/workflows/wf-1/history"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.workflowId").value("wf-1"))
                .andExpect(jsonPath("$.events[0].seq").value(1))
                .andExpect(jsonPath("$.events[0].eventType").value("WorkflowExecutionStarted"))
                .andExpect(jsonPath("$.events[0].attributes.input.topic").value("agents"))
                .andExpect(jsonPath("$.events[0].attributes.commandEvent").doesNotExist())
                .andExpect(jsonPath("$.events[1].eventType").value("WorkflowTaskScheduled"));
    }
}
