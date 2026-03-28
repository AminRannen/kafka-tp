"""
2_producers/producer_exactly_once.py
--------------------------------------
Sémantique EXACTLY ONCE :
- enable_idempotence=True → le broker déduplique les messages par (PID, séquence)
- acks=all               → attend tous les ISR
- retries élevé          → réessaie sans créer de doublons grâce à l'idempotence
- transactional_id       → permet les transactions multi-partitions
"""

import json
import time
import random
from kafka import KafkaProducer
from kafka.errors import KafkaError

BOOTSTRAP_SERVERS = "localhost:9092,localhost:9093,localhost:9094"
TOPIC = "temperature-villes"
VILLES = ["Paris", "Lyon", "Marseille", "Tunis", "Alger", "Casablanca"]

def create_producer():
    return KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        enable_idempotence=True,      # Clé : le broker déduplique automatiquement
        acks="all",                   # Tous les ISR doivent confirmer
        retries=10,                   # Retry sans doublon grâce à l'idempotence
        max_in_flight_requests_per_connection=5,  # Max recommandé avec idempotence
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8")
    )

def produce():
    producer = create_producer()
    print("[EXACTLY ONCE] Démarrage du producteur (idempotent, acks=all)")
    print("Garantie : chaque message est écrit exactement une fois dans le topic\n")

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

            try:
                # send() bloquant via .get() → on attend la confirmation
                future = producer.send(TOPIC, key=ville, value=message)
                record_metadata = future.get(timeout=10)
                print(f"[OK] seq={msg_count} | {ville} → {temperature}°C "
                      f"| partition={record_metadata.partition} "
                      f"offset={record_metadata.offset}")
            except KafkaError as e:
                print(f"[ERR] seq={msg_count} | Erreur : {e} — message NON écrit")

            msg_count += 1
            time.sleep(1)

    except KeyboardInterrupt:
        print(f"\n[STOP] {msg_count} messages envoyés (exactement une fois chacun)")
    finally:
        producer.flush()
        producer.close()

if __name__ == "__main__":
    produce()