"""
3_consumers/consumer_exactly_once.py
--------------------------------------
Sémantique EXACTLY ONCE (côté consommateur) :
- On utilise un set d'IDs déjà traités pour détecter les doublons
- En production : stocker les offsets dans la même transaction que le résultat
  (ex: base de données transactionnelle)
- enable_idempotence côté producteur + déduplication côté consommateur
  = exactly once end-to-end
- SLEEP_S : variable pour ralentir la consommation
"""

import json
import time
from kafka import KafkaConsumer

BOOTSTRAP_SERVERS = "localhost:9092,localhost:9093,localhost:9094"
TOPIC = "temperature-villes"
GROUP_ID = "consumer-exactly-once"
SLEEP_S = 0   # Secondes de pause (modifiable pour exercice 4)

def create_consumer():
    return KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=GROUP_ID,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        # Isolation level read_committed : ne lit que les messages
        # écrits par des producteurs qui ont commité leur transaction
        isolation_level="read_committed",
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        key_deserializer=lambda k: k.decode("utf-8") if k else None
    )

def consume():
    consumer = create_consumer()
    print(f"[EXACTLY ONCE] Consommateur démarré (group={GROUP_ID}, sleep={SLEEP_S}s)")
    print("Comportement : isolation=read_committed + déduplication par seq\n")

    processed_seqs = set()   # Déduplication en mémoire (en prod : stocker en BDD)
    msg_count = 0
    duplicate_count = 0

    try:
        for record in consumer:
            data = record.value
            seq = data.get("seq")

            # Déduplication : si on a déjà traité ce seq → skip
            if seq in processed_seqs:
                duplicate_count += 1
                print(f"  [DUPLICATE SKIPPED] seq={seq} déjà traité")
                consumer.commit()
                continue

            # Traitement
            if SLEEP_S > 0:
                time.sleep(SLEEP_S)

            print(f"[PROCESSED] offset={record.offset} | partition={record.partition} "
                  f"| seq={seq} | {data.get('ville')} → {data.get('temperature')}°C")

            # Marquer comme traité PUIS commiter atomiquement
            processed_seqs.add(seq)
            consumer.commit()
            msg_count += 1

    except KeyboardInterrupt:
        print(f"\n[STOP] traités={msg_count} | doublons ignorés={duplicate_count}")
    finally:
        consumer.close()

if __name__ == "__main__":
    consume()