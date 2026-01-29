import csv
import json
import os
from glob import glob
from google.cloud import pubsub_v1

# Auto-detect service account key JSON in current folder
json_files = glob("*.json")
if not json_files:
    raise FileNotFoundError("No service account JSON key found in this folder.")
os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = os.path.abspath(json_files[0])

PROJECT_ID = "encoded-stage-485823-g3"
#set project id and topic name where messages will be published
TOPIC_ID = "labelsTopic"
CSV_FILE = "Labels.csv"

#create pub sub publisher and construct topic path
publisher = pubsub_v1.PublisherClient()
topic_path = publisher.topic_path(PROJECT_ID, TOPIC_ID)

#clean whitespace
def row_to_dict(row: dict) -> dict:
   
    return {k.strip(): (v.strip() if isinstance(v, str) else v) for k, v in row.items()}

with open(CSV_FILE, newline="", encoding="utf-8") as f:
    reader = csv.DictReader(f)
    if not reader.fieldnames:
        raise ValueError("CSV appears to have no header row.")

    count = 0
    for row in reader:
        record = row_to_dict(row)
        data = json.dumps(record).encode("utf-8") 

        future = publisher.publish(topic_path, data)
        future.result()  # wait for ack (helps debugging/marks)

        count += 1
        print(f"Published record #{count}: {record}")

print(f"Done. Published {count} records to {TOPIC_ID}.")
