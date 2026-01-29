import json
import os
from glob import glob
from google.cloud import pubsub_v1

# Auto-detect service account key JSON in current folder
json_files = glob("*.json")
if not json_files:
    raise FileNotFoundError("No service account JSON key found in this folder.")
os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = os.path.abspath(json_files[0])

#set project id and subscription name to pull messages from
PROJECT_ID = "encoded-stage-485823-g3"
SUBSCRIPTION_ID = "labelsTopic-sub"

subscriber = pubsub_v1.SubscriberClient()
subscription_path = subscriber.subscription_path(PROJECT_ID, SUBSCRIPTION_ID)

#callback triggered whenever message arrives, decodes message data
def callback(message: pubsub_v1.subscriber.message.Message) -> None:
    try:
        payload = message.data.decode("utf-8")
        record = json.loads(payload)  # deserialize JSON -> dict

        # Print
        print("Received record:")
        for k, v in record.items():
            print(f"  {k}: {v}")
        print("-" * 40)

        message.ack()
    except Exception as e:
        print(f"Error processing message: {e}")
        message.nack()
        
#waits for messages and listens indefinitely
print(f"Listening on {subscription_path} ... (Ctrl+C to stop)")
streaming_pull_future = subscriber.subscribe(subscription_path, callback=callback)

try:
    streaming_pull_future.result()
except KeyboardInterrupt:
    streaming_pull_future.cancel()
    print("Stopped.")
