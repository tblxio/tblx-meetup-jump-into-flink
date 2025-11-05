package io.tblx.geofencing;

import java.util.UUID;

public record GeofenceEvent(UUID vin, GeofenceEventType eventType, String stopName, long timestamp) {}
