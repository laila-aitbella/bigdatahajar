"""
Spark Preprocessor pour les données boursières TESLA (Temps Réel - Version Simplifiée)
Nettoie les données et calcule des indicateurs techniques essentiels
"""

import logging
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, lag, avg, stddev, when, 
    unix_timestamp, from_json, expr
)
from pyspark.sql.window import Window
from pyspark.sql.types import (
    StructType, StructField, StringType, 
    DoubleType, IntegerType, BooleanType
)
import sys
import os
import json

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.kafka_config import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC_STOCK
)
from config.mongodb_config import (
    MONGODB_URI,
    MONGODB_DATABASE,
    MONGODB_COLLECTION_PROCESSED
)

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('../logs/spark_preprocessor.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)


class TechnicalIndicatorsRealTime:
    """Indicateurs techniques simplifiés pour le temps réel"""
    
    @staticmethod
    def calculate_sma(df, column, period, output_col):
        """Simple Moving Average"""
        window_spec = Window.partitionBy("ticker").orderBy("market_timestamp").rowsBetween(-(period-1), 0)
        return df.withColumn(output_col, avg(col(column)).over(window_spec))
    
    @staticmethod
    def calculate_rsi(df, column="close", period=14):
        """Relative Strength Index (simplifié)"""
        window_spec = Window.partitionBy("ticker").orderBy("market_timestamp")
        
        # Calculer les variations
        df = df.withColumn("price_change", 
            col(column) - lag(col(column), 1).over(window_spec))
        
        # Gains et pertes
        df = df.withColumn("gain", 
            when(col("price_change") > 0, col("price_change")).otherwise(0))
        df = df.withColumn("loss", 
            when(col("price_change") < 0, -col("price_change")).otherwise(0))
        
        # Moyennes
        window_avg = Window.partitionBy("ticker").orderBy("market_timestamp").rowsBetween(-(period-1), 0)
        df = df.withColumn("avg_gain", avg(col("gain")).over(window_avg))
        df = df.withColumn("avg_loss", avg(col("loss")).over(window_avg))
        
        # RSI
        df = df.withColumn("rs", 
            when(col("avg_loss") != 0, col("avg_gain") / col("avg_loss")).otherwise(100))
        df = df.withColumn("rsi", 100 - (100 / (1 + col("rs"))))
        
        # Nettoyer
        return df.drop("price_change", "gain", "loss", "avg_gain", "avg_loss", "rs")


class SparkPreprocessor:
    """Preprocessor Spark simplifié pour le temps réel"""
    
    def __init__(self):
        """Initialise la session Spark"""
        try:
            logger.info("🚀 Initialisation de Spark Session...")
            
            self.spark = SparkSession.builder \
                .appName("TeslaStockPreprocessingRealTime") \
                .config("spark.jars.packages", 
                       "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,"
                       "org.mongodb.spark:mongo-spark-connector_2.12:3.0.2") \
                .config("spark.mongodb.output.uri", 
                       f"{MONGODB_URI}/{MONGODB_DATABASE}.{MONGODB_COLLECTION_PROCESSED}") \
                .config("spark.sql.streaming.checkpointLocation", "../data/checkpoint") \
                .config("spark.driver.memory", "2g") \
                .config("spark.executor.memory", "2g") \
                .getOrCreate()
            
            self.spark.sparkContext.setLogLevel("WARN")
            logger.info("✅ Spark Session créée avec succès")
            
        except Exception as e:
            logger.error(f"❌ Erreur initialisation Spark: {e}")
            raise
    
    def read_from_kafka(self):
        """Lit les données depuis Kafka en mode streaming"""
        try:
            logger.info(f"📥 Lecture depuis Kafka topic: {KAFKA_TOPIC_STOCK}")
            
            df = self.spark.readStream \
                .format("kafka") \
                .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
                .option("subscribe", KAFKA_TOPIC_STOCK) \
                .option("startingOffsets", "latest") \
                .load()
            
            # Schéma des données
            schema = StructType([
                StructField("ticker", StringType(), True),
                StructField("timestamp", StringType(), True),
                StructField("market_timestamp", StringType(), True),
                StructField("open", DoubleType(), True),
                StructField("high", DoubleType(), True),
                StructField("low", DoubleType(), True),
                StructField("close", DoubleType(), True),
                StructField("volume", IntegerType(), True),
                StructField("change", DoubleType(), True),
                StructField("change_percent", DoubleType(), True),
                StructField("is_historical", BooleanType(), True)
            ])
            
            # Parser JSON
            df = df.selectExpr("CAST(value AS STRING) as json_value") \
                .select(from_json(col("json_value"), schema).alias("data")) \
                .select("data.*")
            
            logger.info("✅ Streaming Kafka configuré")
            return df
            
        except Exception as e:
            logger.error(f"❌ Erreur lecture Kafka: {e}")
            raise
    
    def clean_data(self, df):
        """Nettoie les données (version streaming)"""
        logger.info("🧹 Nettoyage des données...")
        
        # Filtrer les valeurs nulles et aberrantes
        df = df.filter(
            col("close").isNotNull() &
            col("open").isNotNull() &
            col("high").isNotNull() &
            col("low").isNotNull() &
            col("volume").isNotNull() &
            (col("close") > 0) & 
            (col("open") > 0) & 
            (col("high") > 0) & 
            (col("low") > 0) & 
            (col("volume") > 0) &
            (col("high") >= col("low"))
        )
        
        logger.info("✅ Nettoyage terminé")
        return df
    
    def add_technical_indicators(self, df):
        """Ajoute les indicateurs techniques ESSENTIELS pour temps réel"""
        logger.info("📊 Calcul des indicateurs techniques (version légère)...")
        
        # SEULEMENT 3 indicateurs pour le temps réel
        # 1. Moving Averages court et moyen terme
        df = TechnicalIndicatorsRealTime.calculate_sma(df, "close", 7, "ma_7")
        df = TechnicalIndicatorsRealTime.calculate_sma(df, "close", 20, "ma_20")
        
        # 2. RSI
        df = TechnicalIndicatorsRealTime.calculate_rsi(df, "close", 14)
        
        logger.info("✅ Indicateurs calculés")
        return df
    
    def write_to_mongodb(self, batch_df, batch_id):
        """Écrit les données traitées dans MongoDB (compatible Spark 3.5)"""
        try:
            if batch_df.isEmpty():
                logger.info(f"⚠️  Batch {batch_id} vide, ignoré")
                return
            
            logger.info(f"💾 Traitement batch {batch_id} - {batch_df.count()} lignes")
            
            # Convertir en format MongoDB compatible
            batch_df.write \
                .format("mongo") \
                .mode("append") \
                .option("uri", MONGODB_URI) \
                .option("database", MONGODB_DATABASE) \
                .option("collection", MONGODB_COLLECTION_PROCESSED) \
                .save()
            
            logger.info(f"✅ Batch {batch_id} écrit dans MongoDB")
            
        except Exception as e:
            logger.error(f"❌ Erreur écriture MongoDB batch {batch_id}: {e}")
    
    def process_batch(self, batch_df, batch_id):
        """Traite un batch de données"""
        try:
            if batch_df.isEmpty():
                logger.info(f"⚠️  Batch {batch_id} vide")
                return
            
            logger.info(f"⚙️  Traitement batch {batch_id}...")
            
            # Nettoyer
            batch_df = self.clean_data(batch_df)
            
            if batch_df.isEmpty():
                logger.warning(f"⚠️  Batch {batch_id} vide après nettoyage")
                return
            
            # Ajouter indicateurs
            batch_df = self.add_technical_indicators(batch_df)
            
            # Écrire dans MongoDB
            self.write_to_mongodb(batch_df, batch_id)
            
        except Exception as e:
            logger.error(f"❌ Erreur traitement batch {batch_id}: {e}")
            import traceback
            logger.error(traceback.format_exc())
    
    def run_streaming(self):
        """Lance le preprocessing en mode streaming"""
        logger.info("=" * 70)
        logger.info("🚀 DÉMARRAGE DU PREPROCESSING TEMPS RÉEL")
        logger.info("=" * 70)
        logger.info(f"📊 Topic Kafka: {KAFKA_TOPIC_STOCK}")
        logger.info(f"📊 MongoDB: {MONGODB_DATABASE}.{MONGODB_COLLECTION_PROCESSED}")
        logger.info(f"📊 Indicateurs: MA7, MA20, RSI14")
        logger.info("=" * 70)
        
        try:
            # Lire depuis Kafka
            df = self.read_from_kafka()
            
            # Traiter en micro-batch
            query = df.writeStream \
                .foreachBatch(lambda batch_df, batch_id: self.process_batch(batch_df, batch_id)) \
                .outputMode("append") \
                .trigger(processingTime='10 seconds') \
                .start()
            
            logger.info("✅ Streaming démarré - En attente de données...")
            logger.info("💡 Ctrl+C pour arrêter")
            
            query.awaitTermination()
            
        except KeyboardInterrupt:
            logger.info("🛑 Arrêt du streaming demandé")
        except Exception as e:
            logger.error(f"❌ Erreur streaming: {e}")
            import traceback
            logger.error(traceback.format_exc())
        finally:
            self.close()
    
    def close(self):
        """Ferme la session Spark"""
        if self.spark:
            self.spark.stop()
            logger.info("✅ Spark Session fermée")


def main():
    """Point d'entrée"""
    try:
        preprocessor = SparkPreprocessor()
        preprocessor.run_streaming()
    except Exception as e:
        logger.error(f"❌ Erreur fatale: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()