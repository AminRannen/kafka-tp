"""
2_producers/producer_at_least_once.py
---------------------------------------
Sémantique AT LEAST ONCE :
- acks=all  → attend confirmation de tous les ISR
- retries=5 → réessaie jusqu'à 5 fois en cas d'erreur
- Risque : doublons si le broker confirme mais le réseau coupe avant que
           le producteur reçoive l'ACK → il renvoie le même message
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
        acks="all",               # Attend tous les ISR
        retries=5,                # Réessaie 5 fois
        retry_backoff_ms=500,     # Attend 500ms entre chaque retry
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8")
    )

def on_success(metadata):
    print(f"  [ACK] partition={metadata.partition} offset={metadata.offset}")

def on_error(e):
    print(f"  [ERR] Erreur d'envoi : {e}")

def produce():
    producer = create_producer()
    print("[AT LEAST ONCE] Démarrage du producteur (acks=all, retries=5)")
    print("Risque : doublons possibles si ACK perdu en transit\n")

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
            future = producer.send(TOPIC, key=ville, value=message)
            future.add_callback(on_success)
            future.add_errback(on_error)

            print(f"[SENT] seq={msg_count} | {ville} → {temperature}°C")
            msg_count += 1
            time.sleep(1)

    except KeyboardInterrupt:
        print(f"\n[STOP] Flush en cours...")
        producer.flush()  # S'assure que tous les messages en attente sont envoyés
        print(f"[STOP] {msg_count} messages envoyés (possibles doublons)")
    finally:
        producer.close()

if __name__ == "__main__":
    produce()