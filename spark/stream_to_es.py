#!/usr/bin/env python3
"""
Spark Streaming - Traite les événements ClickStream depuis Kafka
et les envoie à Elasticsearch pour visualisation dans Kibana
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window, count, sum as spark_sum, avg
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, 
    DoubleType, TimestampType
)
import json

# Configuration
KAFKA_BROKER = "kafka:29092"  # Depuis le conteneur Docker
KAFKA_TOPIC = "clickstream-events"
ELASTICSEARCH_HOST = "localhost"  # Pour exécution locale
ELASTICSEARCH_PORT = "9200"
ELASTICSEARCH_INDEX = "clickstream-events"

# Schéma des événements
EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("timestamp", StringType(), True),
    StructField("session_id", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("page", StringType(), True),
    StructField("action", StringType(), True),
    StructField("user_agent", StringType(), True),
    StructField("referrer", StringType(), True),
    StructField("country", StringType(), True),
    StructField("device", StringType(), True),
    StructField("duration", IntegerType(), True),
    StructField("ip_address", StringType(), True),
    StructField("revenue", DoubleType(), True),
    StructField("product_id", StringType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("search_query", StringType(), True),
])

def create_spark_session():
    """Crée et configure la session Spark"""
    spark = SparkSession.builder \
        .appName("ClickStreamAnalyzer") \
        .config("spark.sql.streaming.checkpointLocation", "/tmp/checkpoint") \
        .config("spark.jars.packages", 
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,"
                "org.elasticsearch:elasticsearch-spark-30_2.12:8.13.4") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    return spark

def process_stream(spark):
    """Traite le stream Kafka et envoie à Elasticsearch"""
    
    print("📡 Connexion à Kafka...")
    # Lire depuis Kafka
    df = spark \
        .readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BROKER) \
        .option("subscribe", KAFKA_TOPIC) \
        .option("startingOffsets", "latest") \
        .option("failOnDataLoss", "false") \
        .load()
    
    # Parser les données JSON
    df_parsed = df.select(
        col("key").cast("string").alias("key"),
        from_json(col("value").cast("string"), EVENT_SCHEMA).alias("data"),
        col("timestamp").alias("kafka_timestamp")
    ).select("key", "data.*", "kafka_timestamp")
    
    # Ajouter des colonnes calculées
    df_enriched = df_parsed \
        .withColumn("timestamp_parsed", 
                   col("timestamp").cast("timestamp")) \
        .withColumn("hour", 
                   col("timestamp_parsed").substr(0, 13)) \
        .drop("timestamp_parsed")
    
    # Afficher les données dans la console (pour debug)
    query_console = df_enriched \
        .writeStream \
        .outputMode("append") \
        .format("console") \
        .option("truncate", "false") \
        .trigger(processingTime='10 seconds') \
        .start()
    
    # Envoyer à Elasticsearch
    print(f"📤 Envoi vers Elasticsearch ({ELASTICSEARCH_HOST}:{ELASTICSEARCH_PORT})...")
    
    def write_to_elasticsearch(batch_df, batch_id):
        """Fonction pour écrire chaque batch dans Elasticsearch"""
        try:
            row_count = batch_df.count()
            if row_count > 0:
                # Convertir les colonnes None en null pour Elasticsearch
                batch_df_clean = batch_df.fillna("")
                
                batch_df_clean.write \
                    .format("org.elasticsearch.spark.sql") \
                    .option("es.nodes", ELASTICSEARCH_HOST) \
                    .option("es.port", ELASTICSEARCH_PORT) \
                    .option("es.resource", f"{ELASTICSEARCH_INDEX}/_doc") \
                    .option("es.index.auto.create", "true") \
                    .option("es.mapping.id", "event_id") \
                    .option("es.write.operation", "upsert") \
                    .mode("append") \
                    .save()
                print(f"✅ Batch {batch_id}: {row_count} événements envoyés à Elasticsearch")
            else:
                print(f"ℹ️  Batch {batch_id}: Aucun événement à traiter")
        except Exception as e:
            print(f"❌ Erreur lors de l'envoi du batch {batch_id}: {e}")
            import traceback
            traceback.print_exc()
    
    query_elasticsearch = df_enriched \
        .writeStream \
        .foreachBatch(write_to_elasticsearch) \
        .outputMode("append") \
        .trigger(processingTime='10 seconds') \
        .start()
    
    print("✅ Spark Streaming démarré!")
    print("📊 Traitement des événements en cours...")
    
    # Attendre la fin du stream
    query_console.awaitTermination()
    query_elasticsearch.awaitTermination()

def main():
    """Fonction principale"""
    print("🚀 Démarrage de Spark Streaming...")
    print(f"📡 Kafka: {KAFKA_BROKER}")
    print(f"📝 Topic: {KAFKA_TOPIC}")
    print(f"🔍 Elasticsearch: {ELASTICSEARCH_HOST}:{ELASTICSEARCH_PORT}")
    print(f"📊 Index: {ELASTICSEARCH_INDEX}")
    print("-" * 60)
    
    spark = create_spark_session()
    
    try:
        process_stream(spark)
    except KeyboardInterrupt:
        print("\n⏹️  Arrêt de Spark Streaming...")
    finally:
        spark.stop()
        print("✅ Spark arrêté proprement")

if __name__ == "__main__":
    main()

