package com.example.disposition;

public class DispositionEvent {
    private String id;
    private String sourceSystem;
    private String status;
    private long eventTimestamp;

    public DispositionEvent(String id, String sourceSystem, String status, long eventTimestamp) {
        this.id = id;
        this.sourceSystem = sourceSystem;
        this.status = status;
        this.eventTimestamp = eventTimestamp;
    }

    public String getId() { return id; }
    public String getSourceSystem() { return sourceSystem; }
    public String getStatus() { return status; }
    public long getEventTimestamp() { return eventTimestamp; }
}
