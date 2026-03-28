"""
2_producers/producer_at_most_once.py
-------------------------------------
Sémantique AT MOST ONCE :
- acks=0  → le producteur n'attend AUCUNE confirmation du broker
- retries=0 → aucune nouvelle tentative en cas d'échec
- Risque : perte de messages garantie si le broker crash ou réseau coupe
"""

import json
import time
import random
from kafka import KafkaProducer

BOOTSTRAP_SERVERS = "localhost:9092,localhost:9093,localhost:9094"
TOPIC = "temperature-villes"
VILLES = ["Paris", "Lyon", "Marseille", "Tunis", "Alger", "Casablanca"]

def create_producer():
    return KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        acks=0,           # Pas d'attente de confirmation → fire and forget
        retries=0,        # Aucune retry
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8")
    )

def produce():
    producer = create_producer()
    print("[AT MOST ONCE] Démarrage du producteur (acks=0, retries=0)")
    print("Risque : messages perdus si le broker ne répond pas\n")

    msg_count = 0
    try:
        while True:
            ville = random.choice(VILLES)
            temperature = round(random.uniform(-5, 45), 2)
            message = {
                "ville": ville,
                "temperature": temperature,
                "timestamp": time.time(),
                "seq": msg_count
            }
            # send() non bloquant — on n'appelle pas get() ni flush()
            producer.send(TOPIC, key=ville, value=message)
            print(f"[SENT] seq={msg_count} | {ville} → {temperature}°C  (pas de confirmation)")
            msg_count += 1
            time.sleep(1)

    except KeyboardInterrupt:
        print(f"\n[STOP] {msg_count} messages envoyés (certains ont peut-être été perdus)")
    finally:
        producer.close()

if __name__ == "__main__":
    produce()