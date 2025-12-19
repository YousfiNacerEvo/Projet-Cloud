# ClickStream Analyzer - Web Traffic Analysis

Projet d'analyse de données de navigation web en temps réel utilisant Kafka, Spark, Elasticsearch et Kibana.

## 📋 Description

Ce projet simule et analyse des événements de navigation web (clics, pages vues, achats, etc.) en temps réel. Les données sont générées par un producteur Python, envoyées à Kafka, traitées par Spark Streaming, puis indexées dans Elasticsearch pour visualisation dans Kibana.

## 🏗️ Architecture

```
Producer (Python) → Kafka → Spark Streaming → Elasticsearch → Kibana
```

1. **Producer**: Génère des événements de navigation web simulés
2. **Kafka**: Message broker pour le streaming de données
3. **Spark Streaming**: Traite les données en temps réel
4. **Elasticsearch**: Stocke et indexe les données
5. **Kibana**: Visualise les données avec des dashboards

## 📦 Prérequis

### Logiciels à installer

1. **Docker** et **Docker Compose**
   ```bash
   # Vérifier l'installation
   docker --version
   docker-compose --version
   ```

2. **Python 3.8+**
   ```bash
   python3 --version
   ```

3. **pip** (gestionnaire de paquets Python)
   ```bash
   pip3 --version
   ```

### Installation des dépendances Python

```bash
pip3 install -r requirements.txt
```

## 🚀 Démarrage rapide

### 1. Démarrer les services avec Docker Compose

```bash
docker-compose up -d
```

Cette commande démarre :
- Zookeeper (port 2181)
- Kafka (port 9092)
- Elasticsearch (port 9200)
- Kibana (port 5601)
- Spark Master (ports 7077, 8080)
- Spark Worker

**Note**: Le démarrage peut prendre 1-2 minutes. Vérifiez que tous les services sont prêts :

```bash
docker-compose ps
```

### 2. Vérifier que Kafka est prêt

Attendez quelques secondes, puis créez le topic :

```bash
docker-compose exec kafka kafka-topics --create \
  --bootstrap-server localhost:9092 \
  --replication-factor 1 \
  --partitions 3 \
  --topic clickstream-events
```

Vérifiez que le topic est créé :

```bash
docker-compose exec kafka kafka-topics --list --bootstrap-server localhost:9092
```

### 3. Démarrer le Producer (simulation de clics)

Dans un terminal séparé :

```bash
source venv/bin/activate
cd producer
python3 producer.py
```

Vous devriez voir des messages comme :
```
📤 Événement envoyé: page_view sur /home | Partition: 0, Offset: 0
```

### 4. Démarrer le Consumer Kafka → Elasticsearch

Dans un autre terminal :

```bash
source venv/bin/activate
python3 kafka_to_es.py
```

Le consumer lit les messages depuis Kafka et les envoie à Elasticsearch.

**Note**: Pour utiliser Spark Streaming à la place, voir la section "Configuration avancée" ci-dessous.

### 5. Accéder à Kibana

1. Ouvrez votre navigateur : http://localhost:5601
2. Attendez quelques minutes que les données arrivent
3. Allez dans **Stack Management** → **Index Patterns**
4. Créez un index pattern : `clickstream-events*`
5. Sélectionnez `timestamp` comme champ de temps
6. Créez vos visualisations (voir section Dashboard Kibana)

## 📊 Structure des données

Chaque événement contient :

```json
{
  "event_id": "uuid",
  "timestamp": "2024-01-15T10:30:00",
  "session_id": "uuid",
  "user_id": "user_1234",
  "page": "/products",
  "action": "page_view",
  "user_agent": "Mozilla/5.0...",
  "referrer": "https://www.google.com",
  "country": "FR",
  "device": "desktop",
  "duration": 45,
  "ip_address": "192.168.1.1",
  "revenue": 99.99,  // (si action = purchase)
  "product_id": "prod_123",  // (si action = purchase/add_to_cart)
  "quantity": 2,  // (si action = add_to_cart)
  "search_query": "laptop"  // (si action = search)
}
```

## 🎨 Configuration du Dashboard Kibana

### Créer un Index Pattern

1. Allez dans **Stack Management** → **Index Patterns**
2. Cliquez sur **Create index pattern**
3. Entrez : `clickstream-events*`
4. Sélectionnez `timestamp` comme **Time field**
5. Cliquez sur **Create index pattern**

### Visualisations recommandées

#### 1. Événements par action (Pie Chart)
- **Type**: Pie
- **Slice by**: `action.keyword`
- **Metric**: Count

#### 2. Événements par pays (Vertical Bar)
- **Type**: Vertical Bar
- **X-axis**: `country.keyword`
- **Y-axis**: Count

#### 3. Événements par device (Pie Chart)
- **Type**: Pie
- **Slice by**: `device.keyword`
- **Metric**: Count

#### 4. Timeline des événements (Line Chart)
- **Type**: Line
- **X-axis**: `timestamp` (Date Histogram)
- **Y-axis**: Count

#### 5. Pages les plus visitées (Data Table)
- **Type**: Data Table
- **Rows**: `page.keyword`
- **Metric**: Count
- **Sort**: Top 10

#### 6. Revenus par pays (Horizontal Bar)
- **Type**: Horizontal Bar
- **X-axis**: Sum of `revenue`
- **Y-axis**: `country.keyword`
- **Filter**: `action.keyword = purchase`

#### 7. Sessions actives (Metric)
- **Type**: Metric
- **Metric**: Unique count of `session_id`

### Créer un Dashboard

1. Allez dans **Dashboard** → **Create dashboard**
2. Ajoutez toutes vos visualisations
3. Sauvegardez le dashboard avec un nom (ex: "ClickStream Analytics")

## 🔧 Configuration avancée

### Modifier la fréquence des événements

Dans `producer/producer.py`, modifiez :

```python
SLEEP_INTERVAL = 0.5  # Événements plus fréquents
```

### Changer le topic Kafka

Modifiez `TOPIC_NAME` dans `producer/producer.py` et `KAFKA_TOPIC` dans `spark/stream_to_es.py`.

### Exécuter Spark en local (alternative)

Si vous préférez exécuter Spark en local au lieu de Docker :

```bash
# Installer PySpark
pip3 install pyspark==3.5.0

# Exécuter le script
python3 spark/stream_to_es.py
```

**Note**: Modifiez `KAFKA_BROKER` dans `stream_to_es.py` pour utiliser `localhost:9092` au lieu de `kafka:29092`.

## 🛠️ Commandes utiles

### Voir les logs des services

```bash
docker-compose logs -f kafka
docker-compose logs -f spark-master
docker-compose logs -f elasticsearch
```

### Arrêter tous les services

```bash
docker-compose down
```

### Redémarrer un service spécifique

```bash
docker-compose restart kafka
```

### Vérifier les données dans Elasticsearch

```bash
curl -X GET "localhost:9200/clickstream-events/_search?pretty" -H 'Content-Type: application/json' -d'
{
  "size": 10
}
'
```

### Consommer les messages Kafka directement

```bash
docker-compose exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic clickstream-events \
  --from-beginning
```

## 📈 Métriques et analyses possibles

- **Taux de conversion**: Achat / Vues de page
- **Pages les plus visitées**
- **Trafic par pays**
- **Répartition desktop/mobile**
- **Revenus par période**
- **Sessions actives**
- **Taux de rebond** (sessions avec 1 seule page)
- **Top produits achetés**

## 🐛 Dépannage

### Kafka ne démarre pas
- Vérifiez que Zookeeper est démarré
- Vérifiez les logs : `docker-compose logs kafka`

### Elasticsearch ne démarre pas
- Vérifiez la mémoire disponible (minimum 512MB)
- Vérifiez les logs : `docker-compose logs elasticsearch`

### Spark ne peut pas se connecter à Kafka
- Vérifiez que Kafka est accessible depuis le conteneur Spark
- Utilisez `kafka:29092` dans Docker, `localhost:9092` en local

### Aucune donnée dans Kibana
- Vérifiez que l'index pattern est créé
- Vérifiez que les données arrivent dans Elasticsearch
- Attendez quelques minutes après le démarrage

## 📝 Structure du projet

```
clickstream-analyzer/
├── docker-compose.yml      # Configuration Docker
├── requirements.txt        # Dépendances Python
├── README.md              # Documentation
├── producer/
│   └── producer.py        # Script de simulation de clics
└── spark/
    └── stream_to_es.py    # Script Spark Streaming
```

## 📚 Ressources

- [Kafka Documentation](https://kafka.apache.org/documentation/)
- [Spark Streaming Guide](https://spark.apache.org/docs/latest/streaming-programming-guide.html)
- [Elasticsearch Guide](https://www.elastic.co/guide/en/elasticsearch/reference/current/index.html)
- [Kibana Guide](https://www.elastic.co/guide/en/kibana/current/index.html)

## 👥 Auteur

Projet réalisé dans le cadre d'un projet d'analyse de données en temps réel.

## 📄 Licence

Ce projet est fourni à des fins éducatives.

