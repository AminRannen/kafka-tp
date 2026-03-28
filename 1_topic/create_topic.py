"""
1_topic/create_topic.py
-----------------------
Crée le topic 'temperature-villes' avec RF=3 et 5 partitions
via l'AdminClient kafka-python.
"""

from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

BOOTSTRAP_SERVERS = "localhost:9092,localhost:9093,localhost:9094"
TOPIC_NAME = "temperature-villes"
NUM_PARTITIONS = 5
REPLICATION_FACTOR = 3

def create_topic():
    admin = KafkaAdminClient(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        client_id="admin-create-topic"
    )

    topic = NewTopic(
        name=TOPIC_NAME,
        num_partitions=NUM_PARTITIONS,
        replication_factor=REPLICATION_FACTOR,
        topic_configs={
            "min.insync.replicas": "2",
            "retention.ms": "86400000"   # 24h
        }
    )

    try:
        admin.create_topics([topic])
        print(f"[OK] Topic '{TOPIC_NAME}' créé : {NUM_PARTITIONS} partitions, RF={REPLICATION_FACTOR}")
    except TopicAlreadyExistsError:
        print(f"[INFO] Topic '{TOPIC_NAME}' existe déjà.")
    finally:
        admin.close()

if __name__ == "__main__":
    create_topic()