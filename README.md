# TP Kafka — Sémantiques de Production et Consommation
## Thème : Températures de villes

---

## 🚀 Démarrage rapide

```bash
# 1. Cloner / extraire le projet
cd kafka-tp

# 2. Créer l'environnement virtuel Python
python -m venv venv
venv\Scripts\activate          # Windows
# source venv/bin/activate     # Linux/Mac

# 3. Installer les dépendances
pip install -r requirements.txt

# 4. Démarrer le cluster Kafka
docker-compose up -d

# 5. Attendre ~20s que les brokers démarrent, puis créer le topic
python 1_topic/create_topic.py

# 6. Ouvrir Kafka UI : http://localhost:8080
```

---

## 📁 Structure du projet

```
kafka-tp/
├── docker-compose.yml              # 3 brokers KRaft + Kafka UI
├── requirements.txt
├── config.py                       # BOOTSTRAP, TOPIC, CITIES
│
├── 1_topic/
│   └── create_topic.py             # Création topic RF=3, partitions=5
│
├── 2_producers/
│   ├── producer_at_most_once.py
│   ├── producer_at_least_once.py
│   └── producer_exactly_once.py
│
├── 3_consumers/
│   ├── consumer_at_most_once.py
│   ├── consumer_at_least_once.py
│   └── consumer_exactly_once.py
│
├── 4_consumer_group/
│   ├── producer_continuous.py      # alimente le topic en continu
│   ├── consumer_group.py           # un consommateur du groupe
│   └── run_group.sh                # lance les 3 consommateurs
│
└── 5_failure/
    └── random_broker_killer.sh     # panne aléatoire toutes les 60s
```

---

## 1️⃣ Topic — Questions du TP

### Explication du `docker-compose.yml`

Le fichier définit :
- **3 brokers Kafka** (`broker1`, `broker2`, `broker3`) en mode **KRaft** (sans ZooKeeper)
- **1 Kafka UI** accessible sur `http://localhost:8080`
- Un **réseau Docker interne** `kafka-net` pour la communication inter-brokers
- Des **volumes persistants** pour que les données survivent aux redémarrages

Chaque broker expose deux types de ports :
- Port **externe** (9092/9093/9094) → accès depuis l'hôte Windows
- Port **interne** (19092) → communication entre conteneurs Docker

### Méthode de création du topic

On utilise l'**AdminClient Python** (`confluent-kafka`) dans `1_topic/create_topic.py`.

**Autres méthodes possibles :**
1. `kafka-topics.sh` (CLI dans un conteneur) :
   ```bash
   docker exec broker1 kafka-topics --create \
     --bootstrap-server localhost:9092 \
     --topic temperatures \
     --partitions 5 \
     --replication-factor 3
   ```
2. **Kafka UI** → Topics → Create Topic (interface graphique)
3. **Terraform** avec le provider Kafka (infra-as-code)
4. **Création automatique** si `auto.create.topics.enable=true` (déconseillé en prod)

### RF=3, Partitions=5 — Ce que ça permet

**Replication Factor = 3 :**
- Chaque partition est copiée sur les 3 brokers
- Tolérance à **1 panne broker** sans perte de données
- Si broker1 tombe, broker2 ou broker3 prend le relais comme leader

**Partitions = 5 :**
- Jusqu'à **5 consommateurs** peuvent lire en parallèle (un par partition)
- Meilleur débit en écriture (les messages sont répartis sur 5 partitions)
- Permet la **scalabilité horizontale**

### ISR (In-Sync Replicas)

L'**ISR** est l'ensemble des réplicas qui sont **à jour** avec le leader.
Un réplica sort de l'ISR s'il prend trop de retard (paramètre `replica.lag.time.max.ms`).
Seuls les membres de l'ISR peuvent devenir leader si le leader tombe.

### `min.insync.replicas`

Nombre minimum de réplicas devant confirmer une écriture quand `acks=all`.

| Paramètre | Valeur |
|-----------|--------|
| Valeur par défaut | **1** (dangereux en prod !) |
| Bonne pratique | **RF - 1** → pour RF=3, mettre **2** |

**Bonne pratique :** `min.insync.replicas = RF - 1`
- Garantit qu'au moins 2 brokers ont le message
- Tolère 1 panne tout en continuant à écrire

**Où le définir :**
- **Niveau broker** : dans `server.properties` → valeur globale
- **Niveau topic** : à la création du topic (comme dans notre script)
- **Niveau producteur** : indirectement via `acks=all` (force le respect du min.insync)

---

## 2️⃣ Producteurs — Questions du TP

### Les 3 types d'écriture

| Sémantique | Pertes | Doublons | Latence | Complexité |
|------------|--------|----------|---------|------------|
| At most once | ✅ Possible | ❌ Jamais | ⚡ Très faible | Simple |
| At least once | ❌ Jamais | ✅ Possible | 🔄 Moyenne | Moyenne |
| Exactly once | ❌ Jamais | ❌ Jamais | 🐢 Plus élevée | Complexe |

### At most once
```bash
python 2_producers/producer_at_most_once.py
```
**Risque de perte :** `acks=0` → le broker ne confirme jamais. Si le réseau coupe juste après l'envoi, le message est perdu sans qu'on le sache.

### At least once
```bash
python 2_producers/producer_at_least_once.py
```
**Risque de doublon :** Si le broker reçoit le message, écrit, mais l'ACK se perd → le producteur ré-essaie → le message est écrit deux fois.

### Exactly once
```bash
python 2_producers/producer_exactly_once.py
```
**Garantie :** `transactional.id` + `enable.idempotence=True` + `acks=all`. Les messages sont écrits par lot atomique. Si un lot échoue → abort → aucun message du lot n'est visible.

---

## 3️⃣ Consommateurs

```bash
# Faire varier la vitesse avec --sleep
python 3_consumers/consumer_at_most_once.py --sleep 1
python 3_consumers/consumer_at_least_once.py --sleep 2
python 3_consumers/consumer_exactly_once.py --sleep 0.5
```

---

## 4️⃣ Groupe de consommateurs

```bash
# Terminal A — producteur continu
python 4_consumer_group/producer_continuous.py

# Terminal B — consommateur rapide
python 4_consumer_group/consumer_group.py --name C1 --sleep 3

# Terminal C — consommateur moyen
python 4_consumer_group/consumer_group.py --name C2 --sleep 5

# Terminal D — consommateur lent
python 4_consumer_group/consumer_group.py --name C3 --sleep 9
```

**Observation des lags :**
Ouvrir `http://localhost:8080` → Consumer Groups → `grp-consumer-group-tp`

**Explication du lag :**
- Le producteur envoie 1 msg/s → 60 msg/min
- C1 consomme 1/3s → 20 msg/min → **lag croissant**
- C3 consomme 1/9s → ~7 msg/min → **lag très croissant**
- Kafka répartit les 5 partitions entre les 3 consommateurs
- Le consommateur le plus lent crée le plus grand lag sur ses partitions

---

## 5️⃣ Scénario de panne

```bash
# Ouvrir Git Bash ou WSL2
bash 5_failure/random_broker_killer.sh
```

**Comportement observé :**

| Composant | Comportement |
|-----------|--------------|
| **At most once** | Peut perdre des messages si le broker tué est le leader |
| **At least once** | Ré-essaie automatiquement, léger délai, aucune perte |
| **Exactly once** | Transaction en cours → abort si timeout, reprise propre |
| **Kafka UI** | Montre le broker comme "offline", puis "recovering" |
| **Cluster** | Élection automatique d'un nouveau leader (ISR) en quelques secondes |

**Clé :** avec RF=3 et min.insync.replicas=2, le cluster tolère **1 panne broker** sans interruption de service.

---

## 🛑 Arrêt propre

```bash
docker-compose down          # arrête les conteneurs
docker-compose down -v       # arrête ET supprime les volumes (reset complet)
```
