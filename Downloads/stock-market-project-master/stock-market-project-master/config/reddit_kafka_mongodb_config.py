import os
from dotenv import load_dotenv

load_dotenv()

class Config:
    # Kafka
    KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
    KAFKA_TOPIC = os.getenv('KAFKA_TOPIC', 'tesla-posts')
    
    # MongoDB
    MONGO_URI = os.getenv('MONGO_URI', 'mongodb://admin:admin123@localhost:27017/')
    MONGO_DB = os.getenv('MONGO_DB', 'stock_market')
    MONGO_COLLECTION = os.getenv('MONGO_COLLECTION', 'tesla_posts')