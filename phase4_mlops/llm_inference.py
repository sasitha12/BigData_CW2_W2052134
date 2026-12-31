import json
import logging
import os
import re
import sys
from pathlib import Path

import pandas as pd
from dotenv import load_dotenv
from openai import OpenAI

# ---------------------------------------------------------
# Configuration
# ---------------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATASET_PATH = PROJECT_ROOT / "data" / "raw" / "warehouse_iot_dataset.csv"
EVIDENCE_DIR = PROJECT_ROOT / "evidence"

PRODUCT_ID = sys.argv[1] if len(sys.argv) > 1 else "P182"
RECORD_LIMIT = 10

load_dotenv(PROJECT_ROOT / ".env")

ENDPOINT = os.getenv("FOUNDRY_ENDPOINT")
API_KEY = os.getenv("FOUNDRY_API_KEY")
DEPLOYMENT = os.getenv("FOUNDRY_DEPLOYMENT")

logging.basicConfig(
    level=logging.INFO,
    format="%(levelname)s: %(message)s"
)
logger = logging.getLogger(__name__)


# ---------------------------------------------------------
# Validate configuration
# ---------------------------------------------------------

def check_configuration():
    missing = [
        name for name, value in {
            "FOUNDRY_ENDPOINT": ENDPOINT,
            "FOUNDRY_API_KEY": API_KEY,
            "FOUNDRY_DEPLOYMENT": DEPLOYMENT,
        }.items()
        if not value
    ]

    if missing:
        raise OSError(
            "Missing environment variables: " + ", ".join(missing)
        )

    if not DATASET_PATH.exists():
        raise FileNotFoundError(
            f"Dataset not found: {DATASET_PATH}"
        )


# ---------------------------------------------------------
# Select 10 source-derived records and build context
# ---------------------------------------------------------

def build_summary_context(product_id):
    df = pd.read_csv(DATASET_PATH)

    required_columns = [
        "Timestamp",
        "Product_ID",
        "Warehouse_ID",
        "Current_Stock_Level",
        "Stock_Capacity",
        "Actual_Demand",
        "Temperature_C",
        "Humidity_%",
        "Transport_Delay_sec",
        "Target",
    ]

    missing_columns = [
        column for column in required_columns
        if column not in df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Dataset is missing required columns: {missing_columns}"
        )

    df["Timestamp"] = pd.to_datetime(
        df["Timestamp"], errors="coerce"
    )

    product_records = df[
        df["Product_ID"].astype(str) == str(product_id)
    ].copy()

    product_records = product_records.dropna(
        subset=required_columns
    ).sort_values("Timestamp")

    source_record_count = len(product_records)

    if source_record_count < RECORD_LIMIT:
        raise ValueError(
            f"Product {product_id} has only "
            f"{source_record_count} valid records; "
            f"{RECORD_LIMIT} are required."
        )

    selected = product_records.head(RECORD_LIMIT).copy()

    numeric_columns = [
        "Current_Stock_Level",
        "Stock_Capacity",
        "Actual_Demand",
        "Temperature_C",
        "Humidity_%",
        "Transport_Delay_sec",
        "Target",
    ]

    for column in numeric_columns:
        selected[column] = pd.to_numeric(
            selected[column], errors="raise"
        )

    def statistics(column):
        values = selected[column]
        return {
            "average": round(float(values.mean()), 2),
            "minimum": round(float(values.min()), 2),
            "maximum": round(float(values.max()), 2),
        }

    at_risk = int((selected["Target"] == 1).sum())
    other_status = int((selected["Target"] == 0).sum())

    records = selected[
        [
            "Timestamp",
            "Warehouse_ID",
            "Current_Stock_Level",
            "Stock_Capacity",
            "Actual_Demand",
            "Temperature_C",
            "Humidity_%",
            "Transport_Delay_sec",
            "Target",
        ]
    ].copy()

    records["Timestamp"] = (
        records["Timestamp"].dt.strftime("%Y-%m-%d %H:%M:%S")
    )

    records = records.where(pd.notna(records), None)
    record_list = records.to_dict(orient="records")

    facts = {
        "product_id": str(product_id),
        "records_summarised": len(selected),
        "source_record_count": source_record_count,
        "period": {
            "first_timestamp": selected["Timestamp"].min().strftime(
                "%Y-%m-%d %H:%M:%S"
            ),
            "last_timestamp": selected["Timestamp"].max().strftime(
                "%Y-%m-%d %H:%M:%S"
            ),
        },
        "warehouses": sorted(
            selected["Warehouse_ID"].astype(str).unique().tolist()
        ),
        "stock": statistics("Current_Stock_Level"),
        "capacity": statistics("Stock_Capacity"),
        "actual_demand": statistics("Actual_Demand"),
        "temperature_c": statistics("Temperature_C"),
        "humidity_percent": statistics("Humidity_%"),
        "transport_delay_sec": statistics("Transport_Delay_sec"),
        "inventory_status": {
            "stock_below_demand_records": at_risk,
            "other_records": other_status,
            "at_risk_percentage": round(
                at_risk / len(selected) * 100, 1
            ),
            "definition": (
                "Target=1 means Current_Stock_Level < Actual_Demand; "
                "Target=0 means otherwise."
            ),
        },
        "source_records": record_list,
    }

    return facts


# ---------------------------------------------------------
# Model instructions
# ---------------------------------------------------------

SYSTEM_PROMPT = """
You are a warehouse operations analyst.

Summarise ONLY the source-derived facts supplied in the user message.

Coverage requirements:
- Include at least one key finding about Temperature_C.
- Include at least one key finding about Transport_Delay_sec.
- Where useful, include stock, capacity, demand and inventory-status findings.
- Include every field used in the findings in evidence_fields.
- Do not imply that temperature or transport delays caused inventory shortages.

Rules:
- Use only the supplied facts.
- Do not invent or estimate measurements, statistics or percentages.
- Do not invent customer reviews, customer quotations, people or sensor
  measurements.
- Do not claim that a value was measured if it is not in the supplied facts.
- Do not make unsupported causal claims.
- If the facts do not support a statement, leave it out.
- Use only the permitted evidence field names listed below.
- Return exactly one JSON object and no surrounding markdown.
- Do not describe inventory shortages as frequent or recurring unless the supplied facts establish a repeated pattern.
- Base the recommended action on investigating and addressing the identified stock-below-demand records.

The JSON object must contain exactly these three keys:
1. key_findings: an array of 1 to 5 concise factual strings.
2. evidence_fields: an array of field names used to support the findings.
3. recommended_action: one concise operational recommendation supported
   by the supplied facts.

Permitted evidence field names:
Current_Stock_Level, Stock_Capacity, Actual_Demand, Temperature_C,
Humidity_%, Transport_Delay_sec, Target, Warehouse_ID, Timestamp.
"""


# ---------------------------------------------------------
# Model request
# ---------------------------------------------------------

def call_model(client, facts, feedback=None):
    context = json.dumps(facts, indent=2, ensure_ascii=False)

    user_message = (
        "Summarise the following source-derived warehouse records.\n\n"
        f"FACTS:\n{context}\n\n"
        "Return the required JSON object."
    )

    if feedback:
        user_message += (
            "\n\nYour previous response failed validation. "
            "Correct the following issue and return valid JSON only:\n"
            + feedback
        )

    response = client.chat.completions.create(
        model=DEPLOYMENT,
        messages=[
            {"role": "system", "content": SYSTEM_PROMPT},
            {"role": "user", "content": user_message},
        ],
        temperature=0,
        max_tokens=400,
        response_format={"type": "json_object"},
    )

    return response.choices[0].message.content


# ---------------------------------------------------------
# Validate JSON structure and numerical grounding
# ---------------------------------------------------------

def validate_output(raw_output, facts):
    try:
        result = json.loads(raw_output)
    except json.JSONDecodeError as error:
        raise ValueError(f"Invalid JSON: {error}")

    required_keys = {
        "key_findings",
        "evidence_fields",
        "recommended_action",
    }

    if not isinstance(result, dict) or set(result.keys()) != required_keys:
        raise ValueError(
            "JSON must contain exactly key_findings, "
            "evidence_fields and recommended_action."
        )

    findings = result["key_findings"]
    evidence = result["evidence_fields"]
    action = result["recommended_action"]

    if not isinstance(findings, list) or not 1 <= len(findings) <= 5:
        raise ValueError(
            "key_findings must contain between 1 and 5 strings."
        )

    if not all(isinstance(item, str) and item.strip() for item in findings):
        raise ValueError("Every key finding must be a non-empty string.")

    if not isinstance(evidence, list):
        raise TypeError("evidence_fields must be an array.")

    if not all(isinstance(item, str) for item in evidence):
        raise ValueError("Every evidence field must be a string.")

    allowed_fields = {
        "Current_Stock_Level",
        "Stock_Capacity",
        "Actual_Demand",
        "Temperature_C",
        "Humidity_%",
        "Transport_Delay_sec",
        "Target",
        "Warehouse_ID",
        "Timestamp",
    }

    if not set(evidence).issubset(allowed_fields):
        raise ValueError("An unknown evidence field was returned.")

    if len(evidence) != len(set(evidence)):
        raise ValueError("Duplicate evidence fields were returned.")

    if not isinstance(action, str) or not action.strip():
        raise ValueError("recommended_action must be a non-empty string.")

    # Collect numeric values present in the supplied facts.
    supplied_numbers = set()

    def collect_numbers(value):
        if isinstance(value, dict):
            for item in value.values():
                collect_numbers(item)
        elif isinstance(value, list):
            for item in value:
                collect_numbers(item)
        elif isinstance(value, (int, float)) and not isinstance(value, bool):
            supplied_numbers.add(round(float(value), 2))

    collect_numbers(facts)

    # Reject numbers in findings that are not grounded in the input.
    for finding in findings:
        numbers = re.findall(r"(?<![A-Za-z])[-+]?\d+(?:\.\d+)?", finding)

        for number in numbers:
            numeric_value = round(float(number), 2)

            if not any(
                abs(numeric_value - supplied) <= 0.051
                for supplied in supplied_numbers
            ):
                raise ValueError(
                    f"Finding contains an unsupported number: {number}"
                )

    return result


# ---------------------------------------------------------
# Retry once if validation fails
# ---------------------------------------------------------

def summarise(client, facts):
    feedback = None

    for attempt in (1, 2):
        raw_output = call_model(client, facts, feedback)

        try:
            validated = validate_output(raw_output, facts)
            logger.info("Model output passed validation.")
            return validated

        except ValueError as error:
            logger.warning(
                "Attempt %d rejected: %s", attempt, error
            )
            feedback = str(error)

    raise RuntimeError(
        "Model output failed validation twice. No output was saved."
    )


# ---------------------------------------------------------
# Main execution
# ---------------------------------------------------------

def main():
    check_configuration()

    logger.info("Preparing source records for product %s", PRODUCT_ID)

    facts = build_summary_context(PRODUCT_ID)

    print("\n--- SOURCE-DERIVED SUMMARY CONTEXT ---")
    print(json.dumps(facts, indent=2, ensure_ascii=False))

    client = OpenAI(
        api_key=API_KEY,
        base_url=ENDPOINT,
    )

    logger.info("Calling Foundry deployment: %s", DEPLOYMENT)

    summary = summarise(client, facts)

    output = {
        "model": DEPLOYMENT,
        "input_facts": facts,
        "validated_summary": summary,
    }

    EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)

    output_path = (
        EVIDENCE_DIR / f"phase4_llm_output_{PRODUCT_ID}.json"
    )

    with output_path.open("w", encoding="utf-8") as file:
        json.dump(output, file, indent=2, ensure_ascii=False)

    print("\n--- VALIDATED MODEL SUMMARY ---")
    print(json.dumps(summary, indent=2, ensure_ascii=False))

    logger.info("Validated output saved to: %s", output_path)


if __name__ == "__main__":
    try:
        main()
    except Exception:
        logger.exception("LLM inference failed")
        sys.exit(1)
