package dev.conductor.testkit;

/** Activity code: does the real work. Returns the result as JSON (or null). Throwing fails the attempt. */
@FunctionalInterface
public interface ActivityFunction {
    String execute(ActivityContext ctx, String inputJson) throws Exception;
}
