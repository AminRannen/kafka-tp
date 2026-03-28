# =============================================================
#  config.py — Configuration partagée par tous les scripts
# =============================================================

# Les 3 brokers exposés sur l'hôte Windows via Docker Desktop
BOOTSTRAP = "localhost:9092,localhost:9093,localhost:9094"

# Nom du topic utilisé dans tout le TP
TOPIC = "temperatures"

# Villes utilisées pour générer des données
CITIES = ["Paris", "Lyon", "Marseille", "Bordeaux", "Lille", "Tunis", "Alger", "Casablanca"]
