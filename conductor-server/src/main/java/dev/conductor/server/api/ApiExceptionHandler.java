package dev.conductor.server.api;

import dev.conductor.server.workflow.WorkflowIdConflictException;
import dev.conductor.server.workflow.WorkflowNotFoundException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.servlet.mvc.method.annotation.ResponseEntityExceptionHandler;

/**
 * Maps errors to RFC 9457 problem details ({@code application/problem+json}). Extending
 * {@link ResponseEntityExceptionHandler} also renders Spring MVC's built-in errors (validation failure,
 * malformed JSON, ...) in the same format, so clients handle exactly one error shape.
 */
@RestControllerAdvice
class ApiExceptionHandler extends ResponseEntityExceptionHandler {

    @ExceptionHandler(WorkflowNotFoundException.class)
    ProblemDetail notFound(WorkflowNotFoundException e) {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(HttpStatus.NOT_FOUND, e.getMessage());
        problem.setTitle("Workflow not found");
        return problem;
    }

    @ExceptionHandler(WorkflowIdConflictException.class)
    ProblemDetail conflict(WorkflowIdConflictException e) {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT, e.getMessage());
        problem.setTitle("Workflow ID conflict");
        return problem;
    }
}
