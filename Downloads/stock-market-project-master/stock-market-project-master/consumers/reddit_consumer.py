from kafka import KafkaConsumer
from pymongo import MongoClient
import json
import logging
import re
from datetime import datetime
from config import Config

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(message)s',
    handlers=[
        logging.FileHandler('logs/consumer.log', encoding='utf-8'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

class SimpleConsumer:
    def __init__(self):
        logger.info("=" * 60)
        logger.info("CONSUMER DÉMARRÉ")
        logger.info("=" * 60)
        
        # Kafka
        self.consumer = KafkaConsumer(
            Config.KAFKA_TOPIC,
            bootstrap_servers=[Config.KAFKA_BOOTSTRAP_SERVERS],
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            auto_offset_reset='earliest',
            enable_auto_commit=True,
            group_id='tesla-consumer-group'
        )
        logger.info(f"[OK] Kafka: {Config.KAFKA_TOPIC}")
        
        # MongoDB
        self.mongo_client = MongoClient(Config.MONGO_URI)
        self.db = self.mongo_client[Config.MONGO_DB]
        self.collection = self.db[Config.MONGO_COLLECTION]
        logger.info(f"[OK] MongoDB: {Config.MONGO_DB}.{Config.MONGO_COLLECTION}")
        logger.info("=" * 60)
    
    def clean_text(self, text):
        """Nettoyage avancé"""
        if not text:
            return ""
        
        # Enlever tokens Reddit
        text = re.sub(r'\[link\]', '', text)
        text = re.sub(r'\[comments\]', '', text)
        text = re.sub(r'/u/\w+', '', text)
        text = re.sub(r'/r/\w+', '', text)
        text = re.sub(r'submitted by', '', text)
        
        # Enlever URLs
        text = re.sub(r'http\S+|www\S+|https\S+', '', text, flags=re.MULTILINE)
        
        # Caractères spéciaux
        text = re.sub(r'[^a-zA-Z0-9\s.,!?$-]', ' ', text)
        
        # Espaces
        text = re.sub(r'\s+', ' ', text).strip()
        
        # Lowercase
        text = text.lower()
        
        return text
    
    def process_message(self, data):
        """Traitement du message"""
        
        # Nettoyer
        title_clean = self.clean_text(data.get('title', ''))
        content_clean = self.clean_text(data.get('content', ''))
        
        # Combiner pour analyse
        text_for_analysis = f"{title_clean}. {content_clean}"
        
        # Rejeter si trop court
        if len(text_for_analysis) < 20:
            return None
        
        # Enrichir
        data.update({
            'title_clean': title_clean,
            'content_clean': content_clean,
            'text_for_analysis': text_for_analysis,
            'text_length': len(text_for_analysis),
            'word_count': len(text_for_analysis.split()),
            'processing_timestamp': datetime.now().isoformat()
        })
        
        return data
    
    def consume(self):
        """Consommation"""
        logger.info("\nDÉMARRAGE CONSOMMATION")
        logger.info("Ctrl+C pour arrêter\n")
        
        processed = 0
        saved = 0
        rejected = 0
        
        try:
            for message in self.consumer:
                processed += 1
                
                # Traiter
                data = self.process_message(message.value)
                
                if not data:
                    rejected += 1
                    continue
                
                # Sauvegarder (évite doublons)
                try:
                    result = self.collection.update_one(
                        {'id': data['id']},
                        {'$set': data},
                        upsert=True
                    )
                    
                    if result.upserted_id or result.modified_count:
                        saved += 1
                        logger.info(
                            f"[{saved}] r/{data['subreddit']:18} | "
                            f"{data['title'][:40]}..."
                        )
                
                except Exception as e:
                    logger.error(f"Erreur MongoDB: {e}")
        
        except KeyboardInterrupt:
            logger.info("\n" + "=" * 60)
            logger.info("ARRÊTÉ")
        finally:
            self.consumer.close()
            self.mongo_client.close()
            
            logger.info("=" * 60)
            logger.info(f"Messages traités: {processed}")
            logger.info(f"Sauvegardés: {saved}")
            logger.info(f"Rejetés: {rejected}")
            logger.info(f"Total DB: {self.collection.count_documents({})}")
            logger.info("=" * 60)

def main():
    consumer = SimpleConsumer()
    consumer.consume()

if __name__ == "__main__":
    main()