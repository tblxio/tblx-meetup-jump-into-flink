package io.tblx.geofencing;

import static java.util.stream.Collectors.toMap;

import com.uber.h3core.H3Core;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

public class GeofenceOperator extends KeyedProcessFunction<UUID, VehicleGpsSignal, GeofenceEvent> {

    private static final String GEOFENCE_ZONE_FILE = "geofencezones.csv";
    private static final String NO_BUS_STOP = "NO_BUS_STOP";

    private transient Map<String, String> geofenceZones;
    private transient ValueState<VehicleZoneState> vehicleState;
    private transient H3Core h3;

    @Override
    public void open(OpenContext openContext) throws Exception {
        h3 = H3Core.newInstance();

        // 1. Load geofence <h3_index, cluster_id>
        try (var lines = new BufferedReader(new InputStreamReader(Objects.requireNonNull(
                        Thread.currentThread().getContextClassLoader().getResourceAsStream(GEOFENCE_ZONE_FILE))))
                .lines()) {

            geofenceZones = lines.skip(1)
                    .distinct()
                    .map(line -> line.split(","))
                    .collect(toMap(parts -> parts[0], parts -> parts[1], (zone1, zone2) -> zone1));
        }

        // 2. Create ValueStateDescriptor (no default)
        ValueStateDescriptor<VehicleZoneState> descriptor =
                new ValueStateDescriptor<>("vehicleState", TypeInformation.of(VehicleZoneState.class));

        vehicleState = getRuntimeContext().getState(descriptor);
    }

    @Override
    public void processElement(VehicleGpsSignal signal, Context ctx, Collector<GeofenceEvent> out) throws IOException {

        final var currentH3Cell = h3.latLngToCellAddress(signal.lat(), signal.lon(), 12);
        final var newBusStop = geofenceZones.get(currentH3Cell);
        final var lastBusStop = getOrInitVehicleState().lastBusStop();

        if (!Objects.equals(lastBusStop, NO_BUS_STOP)) {
            if (newBusStop != null) {
                if (!lastBusStop.equals(newBusStop)) {
                    // vehicle switched bus stops
                    out.collect(toLeftEvent(ctx.getCurrentKey(), lastBusStop, signal.timestamp()));
                    out.collect(toEnterEvent(ctx.getCurrentKey(), newBusStop, signal.timestamp()));
                    vehicleState.update(new VehicleZoneState(newBusStop));
                }
            } else {
                // vehicle left the bus stop entirely
                out.collect(toLeftEvent(ctx.getCurrentKey(), lastBusStop, signal.timestamp()));
                vehicleState.update(new VehicleZoneState(NO_BUS_STOP));
            }
        } else {
            if (newBusStop != null) {
                // vehicle enters a bus stop for the first time
                out.collect(toEnterEvent(ctx.getCurrentKey(), newBusStop, signal.timestamp()));
                vehicleState.update(new VehicleZoneState(newBusStop));
            }
        }
    }

    /**
     * Ensures vehicle state is never null.
     * If no previous state exists, initializes it with an empty bus stop.
     */
    private VehicleZoneState getOrInitVehicleState() throws IOException {
        VehicleZoneState state = vehicleState.value();
        if (state == null) {
            state = new VehicleZoneState(NO_BUS_STOP);
            vehicleState.update(state);
        }
        return state;
    }

    private GeofenceEvent toLeftEvent(final UUID vin, final String busStop, final long timestamp) {
        return toEvent(vin, busStop, GeofenceEventType.LEFT, timestamp);
    }

    private GeofenceEvent toEnterEvent(final UUID vin, final String busStop, final long timestamp) {
        return toEvent(vin, busStop, GeofenceEventType.ENTER, timestamp);
    }

    private GeofenceEvent toEvent(
            final UUID vin, final String busStop, final GeofenceEventType eventType, final long timestamp) {
        return new GeofenceEvent(vin, eventType, busStop, timestamp);
    }
}
