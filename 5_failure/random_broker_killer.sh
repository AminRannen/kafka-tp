#!/bin/bash
# 5_failure/random_broker_killer.sh
# Arrête aléatoirement un broker toutes les 60 secondes
# puis le redémarre 20 secondes plus tard
# Usage : bash random_broker_killer.sh

BROKERS=("broker1" "broker2" "broker3")
KILL_INTERVAL=60   # secondes entre chaque kill
RESTART_DELAY=20   # secondes avant le redémarrage

echo "=============================================="
echo " Script de panne aléatoire - Kafka TP5"
echo " Kill interval : ${KILL_INTERVAL}s"
echo " Restart delay : ${RESTART_DELAY}s"
echo " Observer les producteurs/consommateurs !"
echo "=============================================="
echo ""

round=0
while true; do
    round=$((round + 1))

    # Choisir un broker aléatoirement
    INDEX=$((RANDOM % 3))
    TARGET=${BROKERS[$INDEX]}

    echo "[$(date '+%H:%M:%S')] Round $round — Arrêt de $TARGET..."
    docker compose stop "$TARGET"
    echo "[$(date '+%H:%M:%S')] $TARGET arrêté. Attente ${RESTART_DELAY}s..."

    sleep "$RESTART_DELAY"

    echo "[$(date '+%H:%M:%S')] Redémarrage de $TARGET..."
    docker compose start "$TARGET"
    echo "[$(date '+%H:%M:%S')] $TARGET redémarré."

    echo ""
    echo "Prochain kill dans ${KILL_INTERVAL}s... (Ctrl+C pour arrêter)"
    sleep "$KILL_INTERVAL"
done