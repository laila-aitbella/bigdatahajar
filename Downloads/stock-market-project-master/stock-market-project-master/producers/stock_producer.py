"""
Producer Kafka pour récupérer les données boursières de TESLA via Yahoo Finance
"""

import json
import time
import logging
from datetime import datetime
from kafka import KafkaProducer
from kafka.errors import KafkaError
import yfinance as yf
import sys
import os

# Ajouter le dossier parent au path
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.kafka_config import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC_STOCK,
    TICKER_SYMBOL,
    FETCH_INTERVAL_SECONDS
)

# Configuration du logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('../logs/stock_producer.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)


class TeslaStockProducer:
    """Producer Kafka pour les données TESLA"""
    
    def __init__(self):
        """Initialise le producer Kafka et le ticker Yahoo Finance"""
        try:
            self.producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v, default=str).encode('utf-8'),
                acks='all',
                retries=3,
                max_in_flight_requests_per_connection=1,
                compression_type='gzip'
            )
            self.ticker = yf.Ticker(TICKER_SYMBOL)
            logger.info(f"✅ Producer initialisé pour {TICKER_SYMBOL}")
            logger.info(f"✅ Kafka Brokers: {KAFKA_BOOTSTRAP_SERVERS}")
            logger.info(f"✅ Topic: {KAFKA_TOPIC_STOCK}")
            
        except KafkaError as e:
            logger.error(f"❌ Erreur connexion Kafka: {e}")
            raise
        except Exception as e:
            logger.error(f"❌ Erreur initialisation producer: {e}")
            raise
    
    def fetch_current_data(self):
        """
        Récupère les données en temps réel de TESLA
        
        Returns:
            dict: Données formatées ou None en cas d'erreur
        """
        try:
            # Récupérer les données du jour (1 minute d'intervalle)
            data = self.ticker.history(period='1d', interval='1m')
            
            if data.empty:
                logger.warning("⚠️  Aucune donnée récupérée (marché fermé?)")
                return None
            
            # Prendre la dernière ligne (données les plus récentes)
            latest = data.iloc[-1]
            
            # Calculer les métriques
            change = latest['Close'] - latest['Open']
            change_percent = (change / latest['Open']) * 100 if latest['Open'] != 0 else 0
            
            # Formater les données
            stock_data = {
                'ticker': TICKER_SYMBOL,
                'timestamp': datetime.now().isoformat(),
                'market_timestamp': data.index[-1].isoformat(),
                'open': float(latest['Open']),
                'high': float(latest['High']),
                'low': float(latest['Low']),
                'close': float(latest['Close']),
                'volume': int(latest['Volume']),
                'change': float(change),
                'change_percent': float(change_percent),
                'is_historical': False
            }
            
            return stock_data
            
        except Exception as e:
            logger.error(f"❌ Erreur récupération données: {e}")
            return None
    
    def send_to_kafka(self, data):
        """
        Envoie les données vers Kafka
        
        Args:
            data (dict): Données à envoyer
        """
        try:
            future = self.producer.send(KAFKA_TOPIC_STOCK, value=data)
            record_metadata = future.get(timeout=10)
            
            logger.info(
                f"📤 Message envoyé - "
                f"Topic: {record_metadata.topic}, "
                f"Partition: {record_metadata.partition}, "
                f"Offset: {record_metadata.offset}, "
                f"Prix: ${data['close']:.2f}, "
                f"Change: {data['change_percent']:+.2f}%"
            )
            
        except KafkaError as e:
            logger.error(f"❌ Erreur Kafka lors de l'envoi: {e}")
        except Exception as e:
            logger.error(f"❌ Erreur lors de l'envoi vers Kafka: {e}")
    
    def run(self):
        """Boucle principale du producer"""
        logger.info(f"🚀 Démarrage du producer pour {TICKER_SYMBOL}")
        logger.info(f"⏱️  Intervalle de récupération: {FETCH_INTERVAL_SECONDS}s")
        
        try:
            while True:
                # Récupérer les données
                stock_data = self.fetch_current_data()
                
                if stock_data:
                    # Envoyer vers Kafka
                    self.send_to_kafka(stock_data)
                else:
                    logger.warning("⚠️  Aucune donnée à envoyer")
                
                # Attendre avant la prochaine récupération
                time.sleep(FETCH_INTERVAL_SECONDS)
                
        except KeyboardInterrupt:
            logger.info("🛑 Arrêt du producer demandé par l'utilisateur")
        except Exception as e:
            logger.error(f"❌ Erreur critique: {e}")
        finally:
            self.close()
    
    def close(self):
        """Ferme proprement le producer"""
        if self.producer:
            self.producer.flush()
            self.producer.close()
            logger.info("✅ Producer fermé proprement")


def main():
    """Point d'entrée principal"""
    try:
        producer = TeslaStockProducer()
        producer.run()
    except Exception as e:
        logger.error(f"❌ Erreur fatale: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()