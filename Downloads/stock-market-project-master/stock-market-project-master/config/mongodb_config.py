"""
Configuration MongoDB Atlas pour le projet
"""
import os
from dotenv import load_dotenv

# Charger les variables d'environnement
load_dotenv()

# MongoDB Atlas Configuration
MONGODB_URI = os.getenv('MONGODB_URI')
MONGODB_DATABASE = os.getenv('MONGODB_DATABASE', 'stock_market_db')
MONGODB_COLLECTION_STOCK = os.getenv('MONGODB_COLLECTION_STOCK', 'tesla_stock_data')

MONGODB_COLLECTION_PROCESSED = os.getenv('MONGODB_COLLECTION_PROCESSED', 'tesla_stock_processed')

# Collections
COLLECTIONS = {
    'stock': MONGODB_COLLECTION_STOCK,
    'reddit': 'reddit_posts',
    'sentiments': 'processed_sentiments',
    'predictions': 'predictions'
}


# Validation
if not MONGODB_URI:
    raise ValueError("❌ MONGODB_URI non défini dans .env")

print(f"✅ MongoDB Config loaded - Database: {MONGODB_DATABASE}")