#!/bin/bash
# 4_consumer_group/run_group.sh
# Lance les 3 consommateurs en parallèle dans des terminaux séparés
# Usage : bash run_group.sh

echo "Démarrage du groupe de 3 consommateurs..."
echo "Consommateur 1 : 1 message / 3s"
echo "Consommateur 2 : 1 message / 5s"
echo "Consommateur 3 : 1 message / 9s"
echo ""
echo "Observer le lag sur http://localhost:8080"
echo ""

# Lance les 3 consommateurs en arrière-plan
python consumer_group.py --speed 3 &
PID1=$!
echo "[PID $PID1] Consommateur 1 (3s) démarré"

sleep 1

python consumer_group.py --speed 5 &
PID2=$!
echo "[PID $PID2] Consommateur 2 (5s) démarré"

sleep 1

python consumer_group.py --speed 9 &
PID3=$!
echo "[PID $PID3] Consommateur 3 (9s) démarré"

echo ""
echo "Appuie sur Ctrl+C pour arrêter tous les consommateurs"

# Attend et nettoie à l'arrêt
trap "kill $PID1 $PID2 $PID3 2>/dev/null; echo 'Arrêt du groupe'" INT
wait