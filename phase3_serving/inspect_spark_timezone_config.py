from pathlib import Path
import re
import os
import time

script = Path("phase1_lakehouse/scripts/raw_to_silver.py")

print("SPARK TIMEZONE DIAGNOSTIC")
print("=" * 60)

print("\nPYTHON ENVIRONMENT")
print("TZ environment variable:", os.environ.get("TZ"))
print("Python local timezone:", time.tzname)

text = script.read_text(encoding="utf-8")

print("\nTIMEZONE REFERENCES IN PHASE 1 SCRIPT")
print("=" * 60)

matches = re.findall(
    r".{0,120}(?:spark\.sql\.session\.timeZone|timeZone|timezone|TZ).{0,160}",
    text,
    flags=re.IGNORECASE
)

if matches:
    for match in matches:
        print(match.strip())
else:
    print("No explicit timezone configuration found.")

print("\nSPARK SESSION CREATION FUNCTION")
print("=" * 60)

start = text.find("def create_spark_session")

if start >= 0:
    next_function = text.find("\ndef ", start + 1)
    section = text[start:next_function] if next_function >= 0 else text[start:]
    print(section)
else:
    print("Spark session creation function not found.")
