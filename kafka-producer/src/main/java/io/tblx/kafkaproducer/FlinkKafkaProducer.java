package io.tblx.kafkaproducer;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Properties;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

public class FlinkKafkaProducer {
    private static final Logger LOG = LoggerFactory.getLogger(FlinkKafkaProducer.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String TOPIC = "input-signals";
    private static final String BOOTSTRAP_SERVERS =
            System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092");
    private static final String COORDINATES_FILE = "gps_coordinates.csv";
    private static final int NUM_MESSAGES = 50;
    private static final int NUM_VEHICLES = 20_000;

    public static void main(String[] args) {
        LOG.info("Initializing Kafka Producer!");
        LOG.info("Connecting to Kafka at: {}", BOOTSTRAP_SERVERS);

        final var props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.CLIENT_ID_CONFIG, "kafka-producer-app");

        final var coordinates = readGpsCoordinatesFromCsv();

        try (final var producer = new KafkaProducer<String, String>(props);
             final var executor = Executors.newVirtualThreadPerTaskExecutor()) {

            final var random = new Random();

            while (true) {
                final var vehicleSignals = generateVehicleSignals(coordinates);
                sendVehicleSignals(producer, executor, vehicleSignals, random);
                LOG.info("Waiting 30s before next burst of messages...");
                TimeUnit.SECONDS.sleep(30);
            }

        } catch (Exception e) {
            LOG.error("Error in Kafka Producer", e);
            System.exit(1);
        }
    }

    private static void sendVehicleSignals(
            final KafkaProducer<String, String> producer,
            final ExecutorService executor,
            final List<VehicleGpsSignal> signals,
            final Random random) {

        LOG.info("Sending {} messages", signals.size());
        final var startTime = System.currentTimeMillis();

        for (final var signal : signals) {
            executor.submit(() -> {
                try {
                    // Random small delay per message to avoid burst at the exact same time
                    TimeUnit.MILLISECONDS.sleep(random.nextInt(30_000));
                    final var key = signal.vin().toString();
                    final var value = MAPPER.writeValueAsString(signal);
                    final var record = new ProducerRecord<>(TOPIC, key, value);
                    producer.send(record);
                } catch (Exception e) {
                    LOG.error("Error sending signal", e);
                }
            });
        }

        producer.flush();
        final var endTime = System.currentTimeMillis();
        LOG.info("All {} messages scheduled in {} ms", signals.size(), (endTime - startTime));
    }

    private static List<VehicleGpsSignal> generateVehicleSignals(final List<GpsCoordinate> coordinates) {

        final var signals = new ArrayList<VehicleGpsSignal>();
        final var random = new Random();

        final var vehicleIds = new ArrayList<UUID>();
        for (int i = 0; i < NUM_VEHICLES; i++) {
            vehicleIds.add(UUID.randomUUID());
        }

        for (final var vehicleId : vehicleIds) {
            for (int i = 0; i < NUM_MESSAGES; i++) {
                final var randomCoordinate = coordinates.get(random.nextInt(coordinates.size()));
                signals.add(new VehicleGpsSignal(
                        vehicleId, randomCoordinate.lat(), randomCoordinate.lon(), System.currentTimeMillis()));
            }
        }

        return signals;
    }

    private static List<GpsCoordinate> readGpsCoordinatesFromCsv() {
        try (final var inputStream = Objects.requireNonNull(
                FlinkKafkaProducer.class.getClassLoader().getResourceAsStream(COORDINATES_FILE))) {

            try (final var reader = new BufferedReader(new InputStreamReader(inputStream))) {
                return reader.lines()
                        .skip(1)
                        .filter(line -> !line.trim().isEmpty())
                        .map(line -> {
                            var parts = line.split(",");
                            return new GpsCoordinate(
                                    Double.parseDouble(parts[0].trim()), Double.parseDouble(parts[1].trim()));
                        })
                        .toList();
            }

        } catch (Exception e) {
            LOG.error("Error reading CSV file", e);
            return List.of();
        }
    }
}
