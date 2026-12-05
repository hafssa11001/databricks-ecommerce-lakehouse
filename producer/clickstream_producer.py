"""
Producteur Kafka -> Azure Event Hubs (client confluent-kafka / librdkafka)
Simule un clicstream e-commerce avec de vrais IDs Olist.
"""
import json, os, random, re, time, uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

from dotenv import load_dotenv
from confluent_kafka import Producer

HERE = Path(__file__).resolve().parent
load_dotenv(HERE.parent / ".env")

CONN = os.environ["EVENTHUB_CONNECTION_STRING"]
TOPIC = os.getenv("EVENTHUB_NAME", "clickstream").strip()
HOST = re.search(r"sb://([^/]+)/", CONN).group(1)

LATE_RATE = 0.02
LATE_MINUTES = 15
EVENT_TYPES = ["product_view", "add_to_cart", "purchase"]
WEIGHTS = [70, 20, 10]

ids = json.loads((HERE / "sample_ids.json").read_text())
customers, products = ids["customers"], ids["products"]

conf = {
    "bootstrap.servers": f"{HOST}:9093",
    "security.protocol": "SASL_SSL",
    "sasl.mechanisms": "PLAIN",
    "sasl.username": "$ConnectionString",
    "sasl.password": CONN,
}

producer = Producer(conf)

def delivery_callback(err, msg):
    if err is not None:
        print(f"ERREUR livraison : {err}")

def make_event():
    p = random.choice(products)
    ts = datetime.now(timezone.utc)
    late = random.random() < LATE_RATE
    if late:
        ts -= timedelta(minutes=LATE_MINUTES)
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": random.choices(EVENT_TYPES, WEIGHTS)[0],
        "customer_id": random.choice(customers),
        "product_id": p["product_id"],
        "price": p["price"],
        "event_ts": ts.isoformat(),
        "is_late": late,
    }

sent = 0
start = time.time()
try:
    while True:
        e = make_event()
        producer.produce(
            TOPIC,
            key=e["customer_id"],                      # ordonnancement par client
            value=json.dumps(e).encode("utf-8"),
            on_delivery=delivery_callback,
        )
        producer.poll(0)   # traite les callbacks de livraison
        sent += 1
        if sent % 10 == 0:
            print(f"[{sent}] {e['event_type']} envoyé", flush=True)
        time.sleep(1)
except KeyboardInterrupt:
    pass
finally:
    producer.flush(timeout=10)
    print(f"\nTotal envoyé : {sent} événements en {time.time()-start:.0f}s")