from collections import Counter
import json
from confluent_kafka import Consumer

c = Consumer({
    "bootstrap.servers": "localhost:19092,localhost:29092,localhost:39092",
    "group.id": "tp1-py-step3",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
})

c.subscribe(["commandes"])

nb = Counter()
seen_orders = set()
total_msgs = 0

try:
    while True:
        m = c.poll(1.0)
        if m is None:
            continue
        if m.error():
            print("Erreurs consommateur :", m.error())
            continue

        raw = m.value()
        if raw is None:
            c.commit(m)
            continue

        try:
            evt = json.loads(raw.decode("utf-8"))
        except json.JSONDecodeError:
            print("Message ignoré (JSON invalide) :", raw)
            c.commit(m)
            continue

        order_id = evt["order_id"]
        customer_id = evt["customer_id"]

        if order_id in seen_orders:
            # Déjà traité : on ne re-comptabilise pas (idempotence)
            c.commit(m)
            continue

        seen_orders.add(order_id)
        nb[customer_id] += 1
        total_msgs += 1

        if total_msgs % 100 == 0:
            print(f"--- Après {total_msgs} commandes uniques ---")
            print(dict(sorted(nb.items())))

        c.commit(m)
finally:
    c.close()