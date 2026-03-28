# =============================================================
#  4_consumer_group/producer_continuous.py
#
#  Producteur continu pour alimenter le groupe de consommateurs
#  Envoie des messages en continu pour créer du lag observable
# =============================================================

import sys, os, json, time, random
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from confluent_kafka import Producer
from config import BOOTSTRAP, TOPIC, CITIES


def main():
    p = Producer({
        "bootstrap.servers": BOOTSTRAP,
        "acks": "all",
        "enable.idempotence": True,
    })

    print("=== PRODUCTEUR CONTINU (pour le groupe de consommateurs) ===")
    print("Envoie 1 message par seconde. Ctrl+C pour arrêter.\n")

    i = 0
    try:
        while True:
            city = random.choice(CITIES)
            temp = round(random.uniform(-5, 45), 1)
            msg  = json.dumps({"ville": city, "temperature": temp, "seq": i})

            p.produce(TOPIC, value=msg.encode("utf-8"))
            p.poll(0)
            print(f"[PROD] #{i:04d} {city} → {temp}°C")
            i += 1
            time.sleep(1.0)   # 1 message / seconde

    except KeyboardInterrupt:
        print(f"\n[STOP] {i} messages envoyés.")
    finally:
        p.flush(5.0)


if __name__ == "__main__":
    main()
