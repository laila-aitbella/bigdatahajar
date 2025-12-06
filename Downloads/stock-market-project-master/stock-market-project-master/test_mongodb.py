"""Test connexion MongoDB Atlas"""
from pymongo import MongoClient
from dotenv import load_dotenv
import os

load_dotenv()

MONGODB_URI = os.getenv('MONGODB_URI')

try:
    print("🔌 Test connexion MongoDB Atlas...")
    client = MongoClient(MONGODB_URI, serverSelectionTimeoutMS=5000)
    
    # Test ping
    client.admin.command('ping')
    print("✅ MongoDB Atlas connecté!")
    
    # Lister les databases
    print(f"📊 Databases: {client.list_database_names()}")
    
    client.close()
    print("✅ Test réussi!")
    
except Exception as e:
    print(f"❌ Erreur: {e}")