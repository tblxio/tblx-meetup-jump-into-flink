package io.tblx.geofencing;

import java.util.UUID;

public record VehicleGpsSignal(UUID vin, double lat, double lon, long timestamp) {}
