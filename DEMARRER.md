# 🚀 Comment Démarrer le Projet

## 📋 Prérequis

- Docker et Docker Compose installés
- Python 3.8+ installé

## 🎯 Démarrage en 4 étapes

### Étape 1 : Démarrer les services Docker

```bash
./start.sh
```

Ou manuellement :
```bash
docker-compose up -d
```

**⚠️ Important** : Attendez 30-60 secondes que tous les services démarrent complètement, surtout Kafka.

Vérifiez que Kafka est prêt :
```bash
docker-compose ps | grep kafka
```

Vous devriez voir "Up" dans la colonne STATUS.

### Étape 2 : Installer les dépendances Python (si pas déjà fait)

```bash
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

### Étape 3 : Démarrer le Producer (Terminal 1)

```bash
source venv/bin/activate
cd producer
python3 producer.py
```

Vous devriez voir :
```
📤 Événement envoyé: page_view sur /home | Partition: 0, Offset: 0
```

### Étape 4 : Démarrer le Consumer (Terminal 2)

```bash
source venv/bin/activate
python3 kafka_to_es.py
```

Vous devriez voir :
```
📤 Événement 1: page_view sur /home
📊 10 événements traités
```

## ✅ Vérification

### Vérifier que les données arrivent dans Elasticsearch

```bash
curl "http://localhost:9200/clickstream-events/_count?pretty"
```

Vous devriez voir un nombre > 0.

### Vérifier que Kafka reçoit des données

```bash
docker-compose exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic clickstream-events \
  --from-beginning \
  --max-messages 3
```

## 📊 Configurer Kibana

1. **Ouvrez Kibana** : http://localhost:5601

2. **Créez l'Index Pattern** :
   - Menu ☰ → **Stack Management** → **Index Patterns**
   - Cliquez sur **"Create index pattern"**
   - Tapez : `clickstream-events*`
   - Cliquez sur **"Next step"**
   - Sélectionnez `timestamp` comme **Time field**
   - Cliquez sur **"Create index pattern"**

3. **Explorez les données** :
   - Menu ☰ → **Analytics** → **Discover**
   - Les événements devraient s'afficher !

4. **Créez des visualisations** :
   - Suivez le guide : `KIBANA_DASHBOARD.md`

## 🛑 Arrêter le projet

```bash
# Arrêter les scripts Python (Ctrl+C dans chaque terminal)
# Puis arrêter les services Docker :
./stop.sh
```

Ou :
```bash
docker-compose down
```

## 📝 Résumé de l'Architecture

```
Producer (Terminal 1) → Kafka → Consumer (Terminal 2) → Elasticsearch → Kibana
```

- **Producer** : Génère des événements de clics simulés
- **Kafka** : Stocke les messages en streaming
- **Consumer** : Lit depuis Kafka et envoie à Elasticsearch
- **Elasticsearch** : Indexe les données
- **Kibana** : Visualise les données

## 🐛 Problèmes courants

### "Connection refused" pour Kafka
- Attendez 30 secondes après le démarrage
- Vérifiez : `docker-compose ps`

### Le consumer ne reçoit pas de messages
- Vérifiez que le producer est démarré
- Vérifiez : `docker-compose logs kafka`

### Pas de données dans Kibana
- Attendez 1-2 minutes après le démarrage du consumer
- Vérifiez Elasticsearch : `curl http://localhost:9200/clickstream-events/_count`

