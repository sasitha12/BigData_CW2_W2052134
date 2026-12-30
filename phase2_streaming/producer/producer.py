import os
import json
import asyncio
import logging
import uuid
from pathlib import Path
from datetime import datetime, timezone

import pandas as pd
from dotenv import load_dotenv
from azure.eventhub import EventData
from azure.eventhub.aio import EventHubProducerClient


PROJECT_ROOT = Path(__file__).resolve().parents[2]
DATASET_PATH = PROJECT_ROOT / "data" / "raw" / "warehouse_iot_dataset.csv"
ENV_PATH = PROJECT_ROOT / ".env"

load_dotenv(ENV_PATH)

CONNECTION_STRING = os.getenv("EVENTHUB_CONNECTION_STR")
EVENTHUB_NAME = os.getenv("EVENTHUB_NAME", "warehouse-telemetry")
EVENT_RATE = float(os.getenv("EVENT_RATE", "10"))
MAX_EVENTS = int(os.getenv("MAX_EVENTS", "50"))

MAX_RETRIES = 3
RETRY_DELAYS = [2, 4, 8]


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    datefmt="%H:%M:%S"
)

logger = logging.getLogger("warehouse_producer")


def validate_configuration():

    if not CONNECTION_STRING:
        raise ValueError(
            "EVENTHUB_CONNECTION_STR is missing from the .env file."
        )

    if not EVENTHUB_NAME:
        raise ValueError("EVENTHUB_NAME is missing from the .env file.")

    if not 5 <= EVENT_RATE <= 20:
        raise ValueError("EVENT_RATE must be between 5 and 20.")

    if MAX_EVENTS < 0:
        raise ValueError("MAX_EVENTS cannot be negative.")

    if not DATASET_PATH.exists():
        raise FileNotFoundError(f"Dataset not found: {DATASET_PATH}")


def load_source_data():

    df = pd.read_csv(DATASET_PATH)

    required_columns = [
        "Timestamp",
        "Warehouse_ID",
        "Section_ID",
        "Product_ID",
        "Current_Stock_Level",
        "Stock_Capacity",
        "Transport_Delay_sec"
    ]

    missing_columns = [
        column for column in required_columns
        if column not in df.columns
    ]

    if missing_columns:
        raise ValueError(f"Missing dataset columns: {missing_columns}")

    df = df.sort_values("Timestamp").reset_index(drop=True)

    if MAX_EVENTS > 0:
        df = df.head(MAX_EVENTS)

    if df.empty:
        raise ValueError("No source records available for replay.")

    return df


def create_event(row, sequence, replay_start_utc, non_alert_counter):

    stock = float(row["Current_Stock_Level"])
    capacity = float(row["Stock_Capacity"])

    if capacity > 0:
        metric_value = 1 - (stock / capacity)
        metric_value = max(0.0, min(1.0, metric_value))
    else:
        metric_value = 0.0

    if capacity > 0 and (stock / capacity) > 0.75:
        event_type = "alert"
    else:
        event_types = ["rfid_scan", "pick", "pack"]
        event_type = event_types[
            non_alert_counter % len(event_types)
        ]
        non_alert_counter += 1

    event_id = str(
        uuid.uuid5(
            uuid.NAMESPACE_URL,
            f"{DATASET_PATH.name}|{sequence}"
        )
    )

    latency_ms = int(
        float(row["Transport_Delay_sec"]) * 1000
    )

    event = {
        "event_id": event_id,
        "product_id": str(row["Product_ID"]),
        "category": str(row["Warehouse_ID"]),
        "event_type": event_type,
        "metric_value": round(metric_value, 4),
        "latency_ms": latency_ms,
        "event_timestamp": datetime.now(timezone.utc).isoformat(),
        "origin": "replayed_from_kaggle_csv",
        "source_timestamp": str(row["Timestamp"]),
        "replay_start_utc": replay_start_utc,
        "section_id": str(row["Section_ID"])
    }

    return event, non_alert_counter


async def send_event(producer, event):

    event_json = json.dumps(event)

    for retry_number in range(MAX_RETRIES + 1):

        try:
            batch = await producer.create_batch()
            batch.add(EventData(event_json))

            await producer.send_batch(batch)

            return True

        except Exception as error:

            if retry_number == MAX_RETRIES:

                logger.error(
                    "Event %s failed after %s retries: %s",
                    event["event_id"],
                    MAX_RETRIES,
                    error
                )

                return False

            delay = RETRY_DELAYS[retry_number]

            logger.warning(
                "Send failed (retry %s/%s): %s. Retrying in %s seconds.",
                retry_number + 1,
                MAX_RETRIES,
                error,
                delay
            )

            await asyncio.sleep(delay)

    return False


async def run_producer():

    validate_configuration()

    df = load_source_data()
    replay_start_utc = datetime.now(timezone.utc).isoformat()

    logger.info(
        "Replay starting | records=%s | rate=%s events/sec | hub=%s",
        len(df),
        EVENT_RATE,
        EVENTHUB_NAME
    )

    sent_count = 0
    failed_count = 0
    non_alert_counter = 0

    interval = 1.0 / EVENT_RATE

    async with EventHubProducerClient.from_connection_string(
        conn_str=CONNECTION_STRING,
        eventhub_name=EVENTHUB_NAME
    ) as producer:

        for sequence, row in enumerate(
            df.to_dict(orient="records"),
            start=1
        ):

            event, non_alert_counter = create_event(
                row,
                sequence,
                replay_start_utc,
                non_alert_counter
            )

            success = await send_event(producer, event)

            if success:
                sent_count += 1
            else:
                failed_count += 1

            if sequence % 10 == 0 or sequence == len(df):

                logger.info(
                    "Progress | processed=%s/%s | sent=%s | failed=%s",
                    sequence,
                    len(df),
                    sent_count,
                    failed_count
                )

            if sequence < len(df):
                await asyncio.sleep(interval)

    logger.info(
        "Replay finished | sent=%s | failed=%s | total=%s",
        sent_count,
        failed_count,
        len(df)
    )


if __name__ == "__main__":

    try:
        asyncio.run(run_producer())

    except KeyboardInterrupt:
        logger.info(
            "Stopped by user (Ctrl+C). Producer shut down cleanly."
        )

    except Exception:
        logger.exception("Producer stopped because of an error.")
