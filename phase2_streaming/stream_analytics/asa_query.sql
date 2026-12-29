-- Phase 2.2: 10-second tumbling window aggregation per warehouse.
-- Use the replay timestamp supplied by the event producer.

SELECT
    DATEADD(second, -10, System.Timestamp()) AS WindowStart,
    System.Timestamp() AS WindowEnd,
    category,
    COUNT(*) AS EventVolume,
    AVG(metric_value) AS AvgMetricValue,
    MAX(latency_ms) AS MaxLatencyMs
INTO
    [streaming_sink]
FROM
    [warehouse-telemetry] TIMESTAMP BY event_timestamp
GROUP BY
    category,
    TUMBLINGWINDOW(second, 10)
