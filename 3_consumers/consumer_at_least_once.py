"""
3_consumers/consumer_at_least_once.py
---------------------------------------
Sémantique AT LEAST ONCE :
- On traite le message PUIS on commit l'offset
- Si crash après traitement mais avant commit → message retraité au redémarrage
- Risque : doublons de traitement
- SLEEP_S : variable pour ralentir la consommation (exercice 4)
"""

import json
import time
from kafka import KafkaConsumer

BOOTSTRAP_SERVERS = "localhost:9092,localhost:9093,localhost:9094"
TOPIC = "temperature-villes"
GROUP_ID = "consumer-at-least-once"
SLEEP_S = 0   # Secondes de pause entre chaque message (0 = pas de pause)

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
    print(f"[AT LEAST ONCE] Consommateur démarré (group={GROUP_ID}, sleep={SLEEP_S}s)")
    print("Comportement : traitement PUIS commit → risque de doublons\n")

    msg_count = 0
    try:
        for record in consumer:
            # 1. Traitement du message en premier
            data = record.value

            # Simuler un traitement (ex: écriture en base, appel API...)
            if SLEEP_S > 0:
                time.sleep(SLEEP_S)

            print(f"[PROCESSED] offset={record.offset} | partition={record.partition} "
                  f"| {data.get('ville')} → {data.get('temperature')}°C")

            # 2. COMMIT APRES traitement
            # Si crash entre l'étape 1 et ici → le message sera retraité
            consumer.commit()
            print(f"  [COMMITTED] offset={record.offset + 1}")
            msg_count += 1

    except KeyboardInterrupt:
        print(f"\n[STOP] {msg_count} messages consommés")
    finally:
        consumer.close()

if __name__ == "__main__":
    consume()