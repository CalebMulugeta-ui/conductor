package dev.conductor.core;

import java.util.Objects;

/**
 * An opaque JSON value: workflow input, activity result, signal payload.
 *
 * <p>The engine never interprets payloads; it stores and forwards them. Holding raw JSON text keeps
 * core free of a JSON library while still letting the server store payloads as Postgres {@code jsonb}.
 * (The wire format is the protobuf {@code Payload} with encoding {@code json/plain}.) The JSON is not
 * validated here: the server parses it at the API boundary, and {@code jsonb} rejects malformed text.
 */
public record Payload(String json) {
    public Payload {
        Objects.requireNonNull(json, "json");
        if (json.isBlank()) {
            throw new IllegalArgumentException("payload json must not be blank (use JSON null instead)");
        }
    }
}
