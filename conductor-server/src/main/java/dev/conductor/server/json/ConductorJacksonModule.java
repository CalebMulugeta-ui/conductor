package dev.conductor.server.json;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.JsonDeserializer;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.JsonSerializer;
import com.fasterxml.jackson.databind.SerializerProvider;
import com.fasterxml.jackson.databind.module.SimpleModule;
import dev.conductor.core.Payload;
import dev.conductor.core.history.HistoryEvent;
import java.io.IOException;
import org.springframework.stereotype.Component;

/**
 * Jackson support for core types, which can't carry Jackson annotations themselves (core has no
 * dependencies). As a Spring bean, Boot registers it on the application ObjectMapper, so the REST API
 * and the event store serialize identically.
 *
 * <ul>
 *   <li>{@link Payload} is written as embedded raw JSON ({@code "input": {"topic": "x"}}), not as an
 *       escaped string ({@code "input": "{\"topic\"...}"}), so it stays readable and queryable in jsonb.
 *   <li>{@link HistoryEvent}'s derived methods ({@code isCommandEvent}, {@code eventType}) are behavior,
 *       not data, and are excluded from the serialized form.
 * </ul>
 */
@Component
public class ConductorJacksonModule extends SimpleModule {

    public ConductorJacksonModule() {
        super("conductor");
        addSerializer(Payload.class, new PayloadSerializer());
        addDeserializer(Payload.class, new PayloadDeserializer());
        setMixInAnnotation(HistoryEvent.class, HistoryEventMixin.class);
    }

    @JsonIgnoreProperties(value = {"commandEvent", "eventType"}, ignoreUnknown = false)
    private abstract static class HistoryEventMixin {
    }

    private static final class PayloadSerializer extends JsonSerializer<Payload> {
        @Override
        public void serialize(Payload payload, JsonGenerator gen, SerializerProvider serializers) throws IOException {
            // Safe because every Payload reaching here was parsed from JSON (REST body or jsonb column).
            // Payloads arriving over gRPC (M2) must be validated as JSON at that boundary.
            gen.writeRawValue(payload.json());
        }
    }

    private static final class PayloadDeserializer extends JsonDeserializer<Payload> {
        @Override
        public Payload deserialize(JsonParser parser, DeserializationContext ctx) throws IOException {
            // Any JSON value (object, array, string, number, boolean) becomes an opaque payload.
            // A JSON null never reaches here: Jackson maps it to a null Payload.
            JsonNode node = parser.readValueAsTree();
            return new Payload(node.toString());
        }
    }
}
