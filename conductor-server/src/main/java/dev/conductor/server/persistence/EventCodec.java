package dev.conductor.server.persistence;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.conductor.core.history.HistoryEvent;
import java.util.Arrays;
import java.util.Map;
import java.util.stream.Collectors;
import org.springframework.stereotype.Component;

/**
 * Converts history events to/from the {@code (event_type, attributes jsonb)} columns.
 *
 * <p>The type registry is derived from the sealed interface's permitted subclasses, so a new event
 * type is serializable automatically with no registration step to forget. The type name is the simple
 * class name. Renaming an event class would therefore orphan stored history; once real data exists,
 * renames need a migration (or an alias here).
 */
@Component
public class EventCodec {

    private static final Map<String, Class<? extends HistoryEvent>> TYPES =
            Arrays.stream(HistoryEvent.class.getPermittedSubclasses())
                    .map(EventCodec::asEventClass)
                    .collect(Collectors.toUnmodifiableMap(Class::getSimpleName, c -> c));

    private final ObjectMapper mapper;

    public EventCodec(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    public String toJson(HistoryEvent event) {
        try {
            return mapper.writeValueAsString(event);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("cannot serialize " + event.eventType(), e);
        }
    }

    public HistoryEvent fromJson(String eventType, String json) {
        Class<? extends HistoryEvent> type = TYPES.get(eventType);
        if (type == null) {
            throw new IllegalArgumentException("unknown event type '" + eventType + "'");
        }
        try {
            return mapper.readValue(json, type);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("cannot deserialize " + eventType + ": " + json, e);
        }
    }

    @SuppressWarnings("unchecked")
    private static Class<? extends HistoryEvent> asEventClass(Class<?> c) {
        return (Class<? extends HistoryEvent>) c;
    }
}
