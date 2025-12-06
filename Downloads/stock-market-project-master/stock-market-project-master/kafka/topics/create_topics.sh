#!/bin/bash

echo "🚀 Création des topics Kafka..."

# Attendre que Kafka soit prêt
sleep 10


# Créer le topic pour les données TESLA
docker exec kafka kafka-topics --create \
  --bootstrap-server localhost:9092 \
  --topic tesla-stock-data \
  --partitions 3 \
  --replication-factor 1 \
  --if-not-exists

# Créer le topic pour Reddit (pour plus tard)
docker exec kafka kafka-topics --create \
  --bootstrap-server localhost:9092 \
  --topic reddit-posts \
  --partitions 3 \
  --replication-factor 1 \
  --if-not-exists

# Lister les topics
echo "✅ Topics créés:"
docker exec kafka kafka-topics --list --bootstrap-server localhost:9092

echo "✅ Kafka topics setup terminé!"