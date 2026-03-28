"""
4_consumer_group/consumer_group.py
------------------------------------
Groupe de 3 consommateurs avec des vitesses différentes.
Lancer 3 fois en parallèle avec des vitesses différentes :

  python consumer_group.py --speed 3   # consommateur1 : 1 msg / 3s
  python consumer_group.py --speed 5   # consommateur2 : 1 msg / 5s
  python consumer_group.py --speed 9   # consommateur3 : 1 msg / 9s

Tous partagent le même group_id → Kafka répartit les partitions entre eux.
Observer le lag dans Kafka UI : http://localhost:8080
"""

import json
import time
import argparse
from kafka import KafkaConsumer

BOOTSTRAP_SERVERS = "localhost:9092,localhost:9093,localhost:9094"
TOPIC = "temperature-villes"
GROUP_ID = "consumer-group-tp4"

def create_consumer():
    return KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=GROUP_ID,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        auto_commit_interval_ms=1000,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        key_deserializer=lambda k: k.decode("utf-8") if k else None
    )

def consume(speed_seconds: int):
    consumer = create_consumer()
    print(f"[GROUP] Consommateur démarré | group={GROUP_ID} | vitesse=1 msg/{speed_seconds}s")
    print(f"[GROUP] Partitions assignées (après rebalance) : en attente...\n")

    msg_count = 0
    try:
        for record in consumer:
            data = record.value

            # Affiche les partitions assignées à ce consommateur
            assigned = consumer.assignment()
            partitions_str = ",".join([f"p{tp.partition}" for tp in assigned])

            print(f"[MSG #{msg_count}] "
                  f"partition={record.partition} offset={record.offset} "
                  f"| {data.get('ville')} → {data.get('temperature')}°C "
                  f"| mes partitions=[{partitions_str}]")

            # Simuler un traitement lent
            time.sleep(speed_seconds)
            msg_count += 1

    except KeyboardInterrupt:
        print(f"\n[STOP] {msg_count} messages consommés à 1/{speed_seconds}s")
    finally:
        consumer.close()

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Consommateur du groupe TP4")
    parser.add_argument(
        "--speed", type=int, default=3,
        help="Pause en secondes entre chaque message (défaut: 3)"
    )
    args = parser.parse_args()
    consume(args.speed)