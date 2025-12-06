"""
Script de test pour vérifier le preprocessing Spark
"""

import logging
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count as spark_count
import sys
import os

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.mongodb_config import (
    MONGODB_URI,
    MONGODB_DATABASE,
    MONGODB_COLLECTION_PROCESSED
)

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def test_preprocessing():
    """Teste le preprocessing et affiche des statistiques"""
    
    logger.info("=" * 60)
    logger.info("TEST DU PREPROCESSING")
    logger.info("=" * 60)
    
    try:
        # Initialiser Spark
        spark = SparkSession.builder \
            .appName("TestPreprocessing") \
            .config("spark.jars.packages", 
                   "org.mongodb.spark:mongo-spark-connector_2.12:10.2.0") \
            .config("spark.mongodb.read.connection.uri", MONGODB_URI) \
            .config("spark.mongodb.read.database", MONGODB_DATABASE) \
            .config("spark.mongodb.read.collection", MONGODB_COLLECTION_PROCESSED) \
            .getOrCreate()
        
        spark.sparkContext.setLogLevel("WARN")
        
        # Lire les données traitées
        logger.info(f"📥 Lecture depuis: {MONGODB_COLLECTION_PROCESSED}")
        df = spark.read \
            .format("mongodb") \
            .option("database", MONGODB_DATABASE) \
            .option("collection", MONGODB_COLLECTION_PROCESSED) \
            .load()
        
        total_count = df.count()
        logger.info(f"✅ Total documents: {total_count}")
        
        if total_count == 0:
            logger.warning("⚠️  Aucune donnée traitée trouvée!")
            return
        
        # Vérifier les colonnes
        logger.info("\n📊 Colonnes disponibles:")
        expected_indicators = [
            "ma_7", "ma_20", "ma_50", "ma_200",
            "rsi", "macd", "macd_signal", "macd_histogram",
            "bb_upper", "bb_middle", "bb_lower", "bb_bandwidth",
            "volatility_20d", "volume_ma_20"
        ]
        
        for ind in expected_indicators:
            if ind in df.columns:
                non_null = df.filter(col(ind).isNotNull()).count()
                pct = (non_null / total_count) * 100
                logger.info(f"  ✓ {ind}: {non_null}/{total_count} ({pct:.1f}%)")
            else:
                logger.warning(f"  ✗ {ind}: MANQUANT")
        
        # Statistiques descriptives
        logger.info("\n📈 Statistiques des prix:")
        df.select("close", "volume", "rsi", "macd").describe().show()
        
        # Dernières données
        logger.info("\n🔍 Derniers enregistrements:")
        df.orderBy(col("market_timestamp").desc()).limit(5).select(
            "ticker", "market_timestamp", "close", "rsi", "macd", "ma_20"
        ).show(truncate=False)
        
        # Vérifier les nulls par colonne
        logger.info("\n🔍 Vérification des valeurs nulles:")
        null_counts = df.select([
            spark_count(col(c).isNull().cast("int")).alias(c) 
            for c in df.columns
        ])
        null_counts.show()
        
        logger.info("=" * 60)
        logger.info("✅ TEST TERMINÉ")
        logger.info("=" * 60)
        
        spark.stop()
        
    except Exception as e:
        logger.error(f"❌ Erreur test: {e}")
        raise


if __name__ == "__main__":
    test_preprocessing()