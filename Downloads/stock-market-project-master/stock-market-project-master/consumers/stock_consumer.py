"""
Consumer Kafka pour stocker les données TESLA dans MongoDB Atlas
"""

import json
import logging
from kafka import KafkaConsumer
from kafka.errors import KafkaError
from pymongo import MongoClient, errors
from datetime import datetime
import sys
import os

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.kafka_config import KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC_STOCK
from config.mongodb_config import MONGODB_URI, MONGODB_DATABASE, MONGODB_COLLECTION_STOCK

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('../logs/stock_consumer.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)


class StockConsumer:
    """Consumer Kafka → MongoDB Atlas pour données TESLA"""
    
    def __init__(self):
        """Initialise le consumer Kafka et la connexion MongoDB"""
        try:
            # Connexion MongoDB Atlas
            logger.info("🔌 Connexion à MongoDB Atlas...")
            self.mongo_client = MongoClient(
                MONGODB_URI,
                serverSelectionTimeoutMS=5000
            )
            
            # Test de connexion
            self.mongo_client.admin.command('ping')
            logger.info("✅ MongoDB Atlas connecté!")
            
            # Sélectionner la base et collection
            self.db = self.mongo_client[MONGODB_DATABASE]
            self.collection = self.db[MONGODB_COLLECTION_STOCK]
            
            # Créer index sur timestamp pour performance
            self.collection.create_index([("timestamp", -1)])
            self.collection.create_index([("market_timestamp", -1)])
            logger.info(f"✅ Collection: {MONGODB_DATABASE}.{MONGODB_COLLECTION_STOCK}")
            
            # Initialiser le consumer Kafka
            logger.info("🔌 Connexion à Kafka...")
            self.consumer = KafkaConsumer(
                KAFKA_TOPIC_STOCK,
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                auto_offset_reset='earliest',
                enable_auto_commit=True,
                group_id='stock-consumer-group',
                value_deserializer=lambda m: json.loads(m.decode('utf-8'))
                
            )
            logger.info(f"✅ Consumer Kafka connecté - Topic: {KAFKA_TOPIC_STOCK}")
            
        except errors.ServerSelectionTimeoutError as e:
            logger.error(f"❌ Impossible de se connecter à MongoDB Atlas: {e}")
            logger.error("Vérifiez votre connection string et votre IP whitelist")
            raise
        except KafkaError as e:
            logger.error(f"❌ Erreur connexion Kafka: {e}")
            raise
        except Exception as e:
            logger.error(f"❌ Erreur initialisation consumer: {e}")
            raise
    
    def process_message(self, message):
        """
        Traite et stocke un message dans MongoDB
        
        Args:
            message: Message Kafka
        """
        try:
            data = message.value
            
            # Ajouter métadonnées
            data['_kafka_offset'] = message.offset
            data['_kafka_partition'] = message.partition
            data['_ingestion_time'] = datetime.now().isoformat()
            
            # Insérer dans MongoDB
            result = self.collection.insert_one(data)
            
            logger.info(
                f"💾 Stocké - "
                f"Ticker: {data['ticker']}, "
                f"Prix: ${data['close']:.2f}, "
                f"MongoDB ID: {result.inserted_id}, "
                f"Offset: {message.offset}"
            )
            
        except errors.DuplicateKeyError:
            logger.warning(f"⚠️  Document déjà existant - Offset: {message.offset}")
        except Exception as e:
            logger.error(f"❌ Erreur traitement message: {e}")
            logger.error(f"Message: {message.value}")
    
    def run(self):
        """Boucle principale du consumer"""
        logger.info("🚀 Démarrage du consumer TESLA → MongoDB Atlas")
        logger.info(f"📊 Topic Kafka: {KAFKA_TOPIC_STOCK}")
        logger.info(f"📊 MongoDB: {MONGODB_DATABASE}.{MONGODB_COLLECTION_STOCK}")
        
        message_count = 0
        
        try:
            logger.info("⏳ En attente de messages...")
            
            for message in self.consumer:
                self.process_message(message)
                message_count += 1
                
                if message_count % 10 == 0:
                    logger.info(f"📈 Total messages traités: {message_count}")
                
        except KeyboardInterrupt:
            logger.info("🛑 Arrêt du consumer demandé")
        except Exception as e:
            logger.error(f"❌ Erreur critique: {e}")
        finally:
            self.close()
            logger.info(f"✅ Total final: {message_count} messages traités")
    
    def close(self):
        """Ferme proprement les connexions"""
        if self.consumer:
            self.consumer.close()
            logger.info("✅ Consumer Kafka fermé")
        if self.mongo_client:
            self.mongo_client.close()
            logger.info("✅ Connexion MongoDB fermée")


def main():
    """Point d'entrée principal"""
    try:
        consumer = StockConsumer()
        consumer.run()
    except Exception as e:
        logger.error(f"❌ Erreur fatale: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()