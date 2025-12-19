#!/usr/bin/env python3
"""
ClickStream Producer - Simule des événements de navigation web
Envoie les données à Kafka pour traitement
"""

import json
import random
import time
from datetime import datetime
from kafka import KafkaProducer
from kafka.errors import KafkaError
import uuid

# Configuration
KAFKA_BROKER = 'localhost:9092'
TOPIC_NAME = 'clickstream-events'
SLEEP_INTERVAL = 1  # Intervalle entre les événements (en secondes)

# Données de simulation
PAGES = [
    '/home', '/products', '/about', '/contact', '/cart', 
    '/checkout', '/login', '/register', '/profile', '/search',
    '/product/123', '/product/456', '/product/789', '/blog', '/faq'
]

USER_AGENTS = [
    'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36',
    'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36',
    'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36',
    'Mozilla/5.0 (iPhone; CPU iPhone OS 14_0 like Mac OS X) AppleWebKit/605.1.15',
    'Mozilla/5.0 (Android 10; Mobile) AppleWebKit/537.36'
]

REFERRERS = [
    'https://www.google.com', 'https://www.bing.com', 'https://www.facebook.com',
    'https://twitter.com', 'direct', 'https://www.linkedin.com', ''
]

COUNTRIES = ['FR', 'US', 'GB', 'DE', 'ES', 'IT', 'CA', 'AU', 'BR', 'JP']
DEVICES = ['desktop', 'mobile', 'tablet']
ACTIONS = ['page_view', 'click', 'scroll', 'purchase', 'add_to_cart', 'search']

def generate_session_id():
    """Génère un ID de session unique"""
    return str(uuid.uuid4())

def generate_user_id():
    """Génère un ID utilisateur (peut être anonyme)"""
    return f"user_{random.randint(1000, 9999)}"

def generate_event():
    """Génère un événement de clic simulé"""
    event = {
        'event_id': str(uuid.uuid4()),
        'timestamp': datetime.now().isoformat(),
        'session_id': generate_session_id(),
        'user_id': generate_user_id(),
        'page': random.choice(PAGES),
        'action': random.choice(ACTIONS),
        'user_agent': random.choice(USER_AGENTS),
        'referrer': random.choice(REFERRERS),
        'country': random.choice(COUNTRIES),
        'device': random.choice(DEVICES),
        'duration': random.randint(1, 300),  # Durée en secondes
        'ip_address': f"{random.randint(1, 255)}.{random.randint(1, 255)}.{random.randint(1, 255)}.{random.randint(1, 255)}"
    }
    
    # Ajouter des métriques spécifiques selon l'action
    if event['action'] == 'purchase':
        event['revenue'] = round(random.uniform(10.0, 500.0), 2)
        event['product_id'] = f"prod_{random.randint(1, 1000)}"
    elif event['action'] == 'add_to_cart':
        event['product_id'] = f"prod_{random.randint(1, 1000)}"
        event['quantity'] = random.randint(1, 5)
    elif event['action'] == 'search':
        event['search_query'] = random.choice(['laptop', 'phone', 'book', 'shoes', 'watch', 'camera'])
    
    return event

def create_producer():
    """Crée et configure le producteur Kafka"""
    try:
        producer = KafkaProducer(
            bootstrap_servers=[KAFKA_BROKER],
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8') if k else None,
            acks='all',  # Attendre la confirmation de tous les réplicas
            retries=3,
            request_timeout_ms=30000,  # Timeout augmenté
            api_version=(0, 10, 1)  # Version API explicite
        )
        print(f"✅ Producteur Kafka connecté à {KAFKA_BROKER}")
        return producer
    except KafkaError as e:
        print(f"❌ Erreur de connexion à Kafka: {e}")
        raise

def send_event(producer, topic, event):
    """Envoie un événement à Kafka"""
    try:
        # Utiliser user_id comme clé pour garantir l'ordre des événements par utilisateur
        future = producer.send(topic, key=event['user_id'], value=event)
        # Attendre la confirmation
        record_metadata = future.get(timeout=10)
        print(f"📤 Événement envoyé: {event['action']} sur {event['page']} | "
              f"Partition: {record_metadata.partition}, Offset: {record_metadata.offset}")
        return True
    except KafkaError as e:
        print(f"❌ Erreur lors de l'envoi: {e}")
        return False

def main():
    """Fonction principale"""
    print("🚀 Démarrage du ClickStream Producer...")
    print(f"📡 Connexion à Kafka: {KAFKA_BROKER}")
    print(f"📝 Topic: {TOPIC_NAME}")
    print(f"⏱️  Intervalle: {SLEEP_INTERVAL} seconde(s)")
    print("-" * 60)
    
    producer = create_producer()
    event_count = 0
    
    try:
        while True:
            event = generate_event()
            if send_event(producer, TOPIC_NAME, event):
                event_count += 1
                if event_count % 10 == 0:
                    print(f"\n📊 Total d'événements envoyés: {event_count}\n")
            
            time.sleep(SLEEP_INTERVAL)
            
    except KeyboardInterrupt:
        print(f"\n\n⏹️  Arrêt du producteur...")
        print(f"📊 Total d'événements envoyés: {event_count}")
    finally:
        producer.close()
        print("✅ Producteur fermé proprement")

if __name__ == "__main__":
    main()

