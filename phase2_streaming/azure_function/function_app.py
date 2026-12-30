import azure.functions as func
import json
import logging

app = func.FunctionApp()


@app.blob_trigger(
    arg_name="myblob",
    path="streaming-sink/{name}",
    connection="AzureWebJobsStorage"
)
def validate_streaming_window(myblob: func.InputStream):
    logging.info(
        "Processing streaming output blob: %s",
        myblob.name
    )

    try:
        content = myblob.read().decode("utf-8")
    except Exception:
        logging.exception("Unable to read streaming output blob")
        raise

    processed = 0
    alerts = 0

    for line_number, line in enumerate(content.splitlines(), start=1):
        if not line.strip():
            continue

        try:
            record = json.loads(line)

            avg_metric = float(record["AvgMetricValue"])

            telemetry = {
                "blob_name": myblob.name,
                "line_number": line_number,
                "category": record.get("category"),
                "event_volume": record.get("EventVolume"),
                "avg_metric_value": avg_metric,
                "max_latency_ms": record.get("MaxLatencyMs"),
                "coursework_threshold": 0.75,
                "threshold_type": "coursework_only"
            }

            if avg_metric > 0.75:
                alerts += 1
                telemetry["alert"] = True
                telemetry["alert_type"] = "COURSEWORK_THRESHOLD_EXCEEDED"

                logging.warning(
                    "COURSEWORK ALERT: %s",
                    json.dumps(telemetry)
                )
            else:
                telemetry["alert"] = False

                logging.info(
                    "WINDOW_PROCESSED: %s",
                    json.dumps(telemetry)
                )

            processed += 1

        except (json.JSONDecodeError, KeyError, TypeError, ValueError):
            logging.exception(
                "Invalid window record at line %s in %s",
                line_number,
                myblob.name
            )

    logging.info(
        "BLOB_PROCESSING_SUMMARY: %s",
        json.dumps({
            "blob_name": myblob.name,
            "records_processed": processed,
            "alerts_triggered": alerts,
            "coursework_threshold": 0.75,
            "threshold_type": "coursework_only"
        })
    )
