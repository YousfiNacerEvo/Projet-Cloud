#!/bin/bash

# Script de démarrage pour ClickStream Analyzer

set -e

echo "🚀 Démarrage de ClickStream Analyzer..."
echo ""

# Vérifier que Docker est installé
if ! command -v docker &> /dev/null; then
    echo "❌ Docker n'est pas installé. Veuillez l'installer d'abord."
    exit 1
fi

if ! command -v docker-compose &> /dev/null; then
    echo "❌ Docker Compose n'est pas installé. Veuillez l'installer d'abord."
    exit 1
fi

# Démarrer les services
echo "📦 Démarrage des services Docker..."
docker-compose up -d

echo ""
echo "⏳ Attente du démarrage des services (30 secondes)..."
sleep 30

# Vérifier que les services sont prêts
echo ""
echo "🔍 Vérification des services..."

# Vérifier Kafka
if docker-compose ps | grep -q "kafka.*Up"; then
    echo "✅ Kafka est démarré"
else
    echo "⚠️  Kafka n'est pas encore prêt"
fi

# Vérifier Elasticsearch
if docker-compose ps | grep -q "elasticsearch.*Up"; then
    echo "✅ Elasticsearch est démarré"
else
    echo "⚠️  Elasticsearch n'est pas encore prêt"
fi

# Créer le topic Kafka
echo ""
echo "📝 Création du topic Kafka..."
docker-compose exec -T kafka kafka-topics --create \
  --bootstrap-server localhost:9092 \
  --replication-factor 1 \
  --partitions 3 \
  --topic clickstream-events 2>/dev/null || echo "ℹ️  Le topic existe déjà"

# Vérifier que le topic est créé
echo ""
echo "📋 Topics Kafka disponibles:"
docker-compose exec -T kafka kafka-topics --list --bootstrap-server localhost:9092

echo ""
echo "✅ Services démarrés !"
echo ""
echo "📊 Accès aux services:"
echo "   - Kibana:        http://localhost:5601"
echo "   - Elasticsearch: http://localhost:9200"
echo "   - Spark Master:  http://localhost:8080"
echo "   - Kafka:         localhost:9092"
echo ""
echo "📝 Prochaines étapes:"
echo "   1. Installez les dépendances Python: pip3 install -r requirements.txt"
echo "   2. Démarrez le producer: cd producer && python3 producer.py"
echo "   3. Démarrez Spark Streaming (voir README.md)"
echo "   4. Configurez Kibana (voir KIBANA_DASHBOARD.md)"
echo ""

