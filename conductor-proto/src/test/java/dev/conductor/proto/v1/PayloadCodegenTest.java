package dev.conductor.proto.v1;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

/** Proves the protoc toolchain runs in the build and generated code round-trips on the wire. */
class PayloadCodegenTest {

    @Test
    void payloadRoundTripsThroughWireFormat() throws InvalidProtocolBufferException {
        Payload original = Payload.newBuilder()
                .setData(ByteString.copyFrom("{\"topic\":\"durable execution\"}", StandardCharsets.UTF_8))
                .setEncoding("json/plain")
                .build();

        Payload decoded = Payload.parseFrom(original.toByteArray());

        assertThat(decoded).isEqualTo(original);
        assertThat(decoded.getData().toStringUtf8()).contains("durable execution");
    }
}
