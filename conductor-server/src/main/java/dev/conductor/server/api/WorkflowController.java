package dev.conductor.server.api;

import com.fasterxml.jackson.databind.JsonNode;
import dev.conductor.core.Payload;
import dev.conductor.core.history.HistoryEvent;
import dev.conductor.core.history.RecordedEvent;
import dev.conductor.server.workflow.StartResult;
import dev.conductor.server.workflow.StartWorkflowRequest;
import dev.conductor.server.workflow.WorkflowExecution;
import dev.conductor.server.workflow.WorkflowService;
import jakarta.validation.Valid;
import java.net.URI;
import java.time.Instant;
import java.util.List;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.support.ServletUriComponentsBuilder;

/** Public REST API for workflows (SPEC §5.1). */
@RestController
@RequestMapping("/api/v1/workflows")
class WorkflowController {

    private final WorkflowService service;

    WorkflowController(WorkflowService service) {
        this.service = service;
    }

    /** 201 Created for a new workflow; 200 OK if this workflowId already exists (idempotent retry). */
    @PostMapping
    ResponseEntity<WorkflowExecution> start(@Valid @RequestBody StartWorkflowRequest request) {
        StartResult result = service.start(request);
        if (!result.created()) {
            return ResponseEntity.ok(result.execution());
        }
        URI location = ServletUriComponentsBuilder.fromCurrentRequest()
                .path("/{id}")
                .buildAndExpand(result.execution().workflowId())
                .toUri();
        return ResponseEntity.created(location).body(result.execution());
    }

    @GetMapping("/{workflowId}")
    WorkflowExecution get(@PathVariable String workflowId) {
        return service.get(workflowId);
    }

    @GetMapping("/{workflowId}/history")
    HistoryResponse history(@PathVariable String workflowId) {
        List<HistoryEventView> events = service.history(workflowId).stream().map(HistoryEventView::of).toList();
        return new HistoryResponse(workflowId, events);
    }

    /**
     * Sends a signal (e.g. a human approval). The optional JSON body becomes the signal's payload.
     * 202 Accepted: recorded; the workflow reacts asynchronously. 200 OK: a retry whose Idempotency-Key is
     * already in history, so nothing new was recorded. Retrying a signal is therefore always safe.
     */
    @PostMapping("/{workflowId}/signals/{signalName}")
    ResponseEntity<Void> signal(@PathVariable String workflowId, @PathVariable String signalName,
                                @RequestHeader(name = "Idempotency-Key", required = false) String requestId,
                                @RequestBody(required = false) JsonNode body) {
        Payload payload = body == null || body.isNull() ? null : new Payload(body.toString());
        boolean recorded = service.signal(workflowId, signalName, payload, requestId);
        return recorded ? ResponseEntity.accepted().build() : ResponseEntity.ok().build();
    }

    record HistoryResponse(String workflowId, List<HistoryEventView> events) {
    }

    record HistoryEventView(long seq, String eventType, Instant timestamp, HistoryEvent attributes) {
        static HistoryEventView of(RecordedEvent e) {
            return new HistoryEventView(e.seq(), e.event().eventType(), e.recordedAt(), e.event());
        }
    }
}
