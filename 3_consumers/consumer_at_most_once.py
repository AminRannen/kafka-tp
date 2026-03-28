"""
3_consumers/consumer_at_most_once.py
--------------------------------------
Sémantique AT MOST ONCE :
- On commit l'offset AVANT de traiter le message
- Si le traitement crash après le commit → message perdu, jamais retraité
- enable_auto_commit=False pour contrôler manuellement le moment du commit
"""

import json
import time
from kafka import KafkaConsumer

BOOTSTRAP_SERVERS = "localhost:9092,localhost:9093,localhost:9094"
TOPIC = "temperature-villes"
GROUP_ID = "consumer-at-most-once"
SLEEP_MS = 0   # Vitesse de consommation en ms (modifiable)

def create_consumer():
    return KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=GROUP_ID,
        auto_offset_reset="earliest",
        enable_auto_commit=False,   # Commit manuel
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        key_deserializer=lambda k: k.decode("utf-8") if k else None
    )

def consume():
    consumer = create_consumer()
    print(f"[AT MOST ONCE] Consommateur démarré (group={GROUP_ID})")
    print("Comportement : commit avant traitement → risque de perte\n")

    msg_count = 0
    try:
        for record in consumer:
            # 1. COMMIT EN PREMIER — avant tout traitement
            consumer.commit()

            # 2. Si crash ici → message perdu (déjà commité)
            if SLEEP_MS > 0:
                time.sleep(SLEEP_MS / 1000)

            # 3. Traitement du message
            data = record.value
            print(f"[CONSUMED] offset={record.offset} | partition={record.partition} "
                  f"| {data.get('ville')} → {data.get('temperature')}°C "
                  f"[commit déjà fait = risque perte]")
            msg_count += 1

    except KeyboardInterrupt:
        print(f"\n[STOP] {msg_count} messages consommés")
    finally:
        consumer.close()

if __name__ == "__main__":
    consume()