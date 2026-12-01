# producer.py
from confluent_kafka import Producer
import json

p = Producer({
  "bootstrap.servers":"localhost:19092,localhost:29092,localhost:39092",
   "acks": "all",
   "enable.idempotence": True
   })
def rapport(err, msg):
  if err:
    print("Erreur :", err)

for i in range(1000):
  evt = {
    "order_id": i,
    "customer_id": f"C{i % 10:04d}",
    "amount": 10 + i % 50
  }
  p.produce(
    "commandes",
    key=evt["customer_id"],
    value=json.dumps(evt),
    callback=rapport
  )
p.poll(0)
p.flush()
