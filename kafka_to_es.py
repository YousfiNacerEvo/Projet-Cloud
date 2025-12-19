#!/usr/bin/env python3
"""
Kafka Consumer → Elasticsearch
Lit depuis Kafka et envoie directement à Elasticsearch
(Solution complète sans Spark pour éviter les problèmes de compatibilité)
"""

from kafka import KafkaConsumer
import json
import requests
import time

# Configuration
KAFKA_BROKER = 'localhost:9092'
KAFKA_TOPIC = 'clickstream-events'
ELASTICSEARCH_URL = "http://localhost:9200"
ELASTICSEARCH_INDEX = "clickstream-events"

def send_to_elasticsearch(event):
    """Envoie un événement à Elasticsearch"""
    try:
        url = f"{ELASTICSEARCH_URL}/{ELASTICSEARCH_INDEX}/_doc/{event.get('event_id', '')}"
        response = requests.post(url, json=event, timeout=5)
        if response.status_code in [200, 201]:
            return True
        else:
            print(f"❌ Erreur ES: {response.status_code}")
            return False
    except Exception as e:
        print(f"❌ Erreur: {e}")
        return False

def main():
    """Fonction principale"""
    print("🚀 Démarrage du Consumer Kafka → Elasticsearch")
    print(f"📡 Kafka: {KAFKA_BROKER}")
    print(f"📝 Topic: {KAFKA_TOPIC}")
    print(f"🔍 Elasticsearch: {ELASTICSEARCH_URL}")
    print(f"📊 Index: {ELASTICSEARCH_INDEX}")
    print("⏹️  Appuyez sur Ctrl+C pour arrêter")
    print("-" * 60)
    
    # Créer le consumer Kafka
    try:
        consumer = KafkaConsumer(
            KAFKA_TOPIC,
            bootstrap_servers=[KAFKA_BROKER],
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            auto_offset_reset='earliest',  # Lire depuis le début
            enable_auto_commit=True,
            group_id='clickstream-consumer-group'
        )
        print("✅ Connexion à Kafka OK\n")
    except Exception as e:
        print(f"❌ Erreur de connexion à Kafka: {e}")
        return
    
    event_count = 0
    
    try:
        print("📊 En attente de messages depuis Kafka...")
        for message in consumer:
            event = message.value
            if send_to_elasticsearch(event):
                event_count += 1
                if event_count % 10 == 0:
                    print(f"📊 {event_count} événements traités | Dernier: {event.get('action', 'N/A')} sur {event.get('page', 'N/A')}")
                elif event_count <= 5:
                    print(f"📤 Événement {event_count}: {event.get('action', 'N/A')} sur {event.get('page', 'N/A')}")
            
    except KeyboardInterrupt:
        print(f"\n\n⏹️  Arrêt du consumer...")
        print(f"📊 Total d'événements traités: {event_count}")
    finally:
        consumer.close()
        print("✅ Consumer fermé proprement")

if __name__ == "__main__":
    main()

