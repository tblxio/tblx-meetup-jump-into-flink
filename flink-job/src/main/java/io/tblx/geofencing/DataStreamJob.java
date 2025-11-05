package io.tblx.geofencing;

import java.nio.charset.StandardCharsets;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class DataStreamJob {

    private static final Logger LOG = LoggerFactory.getLogger(DataStreamJob.class);
    private static final String BOOTSTRAP_SERVERS =
            System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092");
    private static final String SOURCE_TOPIC = "input-signals";
    private static final String SINK_TOPIC = "output-events";

    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(2);

        final KafkaSource<VehicleGpsSignal> source = KafkaSource.<VehicleGpsSignal>builder()
                .setBootstrapServers(BOOTSTRAP_SERVERS)
                .setTopics(SOURCE_TOPIC)
                .setGroupId("source-processor-group")
                .setStartingOffsets(OffsetsInitializer.latest())
                .setDeserializer(new VehicleGpsSignalDeserializer())
                .build();

        final KafkaSink<GeofenceEvent> sink = KafkaSink.<GeofenceEvent>builder()
                .setBootstrapServers(BOOTSTRAP_SERVERS)
                .setRecordSerializer(KafkaRecordSerializationSchema.<GeofenceEvent>builder()
                        .setTopic(SINK_TOPIC)
                        .setKeySerializationSchema(
                                event -> event.vin().toString().getBytes(StandardCharsets.UTF_8))
                        .setValueSerializationSchema(new GeofenceEventSerializer())
                        .build())
                .build();

        LOG.info(
                "Starting Geofencing DataStream Job with source topic {} and sink topic {}.", SOURCE_TOPIC, SINK_TOPIC);

        final DataStream<GeofenceEvent> dataStream = env.fromSource(
                        source, WatermarkStrategy.noWatermarks(), "Kafka Source")
                .keyBy(VehicleGpsSignal::vin)
                .process(new GeofenceOperator())
                .uid("geofence_operator_v1")
                .name("geofence_operator_v1");

        //  Prints the GeofenceEvent objects to the console/logs for debugging
        dataStream.print("Geofence Debug Sink");

        dataStream.sinkTo(sink).uid("geofence_event_sink_v1").name("geofence_event_sink_v1");

        env.execute("Geofencing DataStream Job");
    }
}
