package io.tblx.geofencing;

import java.io.IOException;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;

public class VehicleGpsSignalDeserializer implements KafkaRecordDeserializationSchema<VehicleGpsSignal> {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Override
    public void deserialize(ConsumerRecord<byte[], byte[]> consumerRecord, Collector<VehicleGpsSignal> collector)
            throws IOException {
        final var gpsSignal = MAPPER.readValue(consumerRecord.value(), VehicleGpsSignal.class);
        collector.collect(gpsSignal);
    }

    @Override
    public TypeInformation<VehicleGpsSignal> getProducedType() {
        return TypeInformation.of(VehicleGpsSignal.class);
    }
}
