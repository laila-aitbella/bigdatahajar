"""
Script pour charger les données historiques de TESLA dans Kafka
"""

import json
import logging
from kafka import KafkaProducer
import yfinance as yf
import sys
import os

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.kafka_config import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC_STOCK,
    TICKER_SYMBOL,
    HISTORICAL_PERIOD,
    HISTORICAL_INTERVAL
)

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


def load_historical_data():
    """Charge les données historiques dans Kafka"""
    
    logger.info("=" * 60)
    logger.info(f"📚 CHARGEMENT DONNÉES HISTORIQUES - {TICKER_SYMBOL}")
    logger.info("=" * 60)
    
    # Initialiser le producer
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v, default=str).encode('utf-8'),
        compression_type='gzip'
    )
    
    # Récupérer les données historiques
    logger.info(f"⏳ Récupération de {HISTORICAL_PERIOD} de données...")
    ticker = yf.Ticker(TICKER_SYMBOL)
    data = ticker.history(period=HISTORICAL_PERIOD, interval=HISTORICAL_INTERVAL)
    
    if data.empty:
        logger.error("❌ Aucune donnée historique récupérée")
        return
    
    logger.info(f"✅ Données récupérées: {len(data)} points")
    logger.info(f"📅 Période: {data.index[0]} à {data.index[-1]}")
    
    # Envoyer chaque point dans Kafka
    count = 0
    errors = 0
    
    for timestamp, row in data.iterrows():
        try:
            stock_data = {
                'ticker': TICKER_SYMBOL,
                'timestamp': timestamp.isoformat(),
                'market_timestamp': timestamp.isoformat(),
                'open': float(row['Open']),
                'high': float(row['High']),
                'low': float(row['Low']),
                'close': float(row['Close']),
                'volume': int(row['Volume']),
                'change': float(row['Close'] - row['Open']),
                'change_percent': float((row['Close'] - row['Open']) / row['Open'] * 100) if row['Open'] != 0 else 0,
                'is_historical': True
            }
            
            producer.send(KAFKA_TOPIC_STOCK, value=stock_data)
            count += 1
            
            if count % 50 == 0:
                logger.info(f"📤 Envoyé: {count}/{len(data)}")
                
        except Exception as e:
            logger.error(f"❌ Erreur envoi point {count}: {e}")
            errors += 1
    
    # Finaliser
    producer.flush()
    producer.close()
    
    logger.info("=" * 60)
    logger.info(f"✅ Chargement terminé!")
    logger.info(f"📊 Total envoyé: {count} points")
    logger.info(f"❌ Erreurs: {errors}")
    logger.info("=" * 60)


if __name__ == "__main__":
    load_historical_data()