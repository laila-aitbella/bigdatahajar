"""
Configuration Kafka pour le projet

"""

import os
from dotenv import load_dotenv

# Charger les variables d'environnement
load_dotenv()

# Kafka Configuration
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
KAFKA_TOPIC_STOCK = os.getenv('KAFKA_TOPIC_STOCK', 'tesla-stock-data')

# Stock Configuration
TICKER_SYMBOL = os.getenv('TICKER_SYMBOL', 'TSLA')
FETCH_INTERVAL_SECONDS = int(os.getenv('FETCH_INTERVAL_SECONDS', '60'))

# Data Configuration
HISTORICAL_PERIOD = '3mo'  # 3 mois de données historiques
HISTORICAL_INTERVAL = '1h'  # Données horaires


print(f"✅ Kafka Config loaded - Bootstrap Servers: {KAFKA_BOOTSTRAP_SERVERS}")

