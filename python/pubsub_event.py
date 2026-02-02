import json
import time
import uuid
import random
from datetime import datetime, timezone

from google.cloud import pubsub_v1

PROJECT_ID = "project-b773968f-9b94-4878-8c3"
TOPIC_ID = "events_raw"

publisher = pubsub_v1.PublisherClient()
topic_path = publisher.topic_path(PROJECT_ID, TOPIC_ID)

EVENT_TYPES = ["purchase", "login", "click", "refund"]

def make_event():
    event_type = random.choice(EVENT_TYPES)
    amount = None

    # only some events have amount
    if event_type in ["purchase", "refund"]:
        amount = round(random.uniform(5, 500), 2)
        # inject occasional anomalies
        if random.random() < 0.01:
            amount = round(random.uniform(5000, 20000), 2)

    return {
        "event_id": str(uuid.uuid4()),
        "event_ts": datetime.now(timezone.utc).isoformat(),
        "user_id": f"user_{random.randint(1, 5000)}",
        "event_type": event_type,
        "amount": amount,
        "ingestion_ts": datetime.now(timezone.utc).isoformat()
    }

def main(n=50, sleep_s=0.2):
    for i in range(n):
        payload = make_event()
        data = json.dumps(payload).encode("utf-8")
        future = publisher.publish(topic_path, data=data)
        msg_id = future.result()
        print(f"[{i+1}/{n}] published message_id={msg_id} event_type={payload['event_type']} amount={payload['amount']}")
        time.sleep(sleep_s)

if __name__ == "__main__":
    main()
