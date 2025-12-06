"""
Batch Processor pour traiter les données historiques déjà dans MongoDB
Alternative au streaming pour le traitement batch
"""

import logging
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lag, avg, stddev, when, unix_timestamp
from pyspark.sql.window import Window
import sys
import os

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.mongodb_config import (
    MONGODB_URI,
    MONGODB_DATABASE,
    MONGODB_COLLECTION_STOCK,
    MONGODB_COLLECTION_PROCESSED
)

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('../logs/batch_processor.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)


class TechnicalIndicatorsBatch:
    """Classe pour calculer les indicateurs techniques en mode batch"""

    @staticmethod
    def calculate_sma(df, column, period, output_col):
        logger.info(f"  Calcul SMA {period} pour {column}...")

        # Drop previous column if exists to avoid ambiguous reference
        if output_col in df.columns:
            df = df.drop(output_col)

        window_spec = Window.orderBy("market_timestamp").rowsBetween(-(period - 1), 0)
        return df.withColumn(output_col, avg(col(column)).over(window_spec))

    @staticmethod
    def calculate_rsi(df, column="close", period=14):
        logger.info(f"  Calcul RSI {period}...")
        window_spec = Window.orderBy("market_timestamp")

        df = df.withColumn("price_change", col(column) - lag(col(column), 1).over(window_spec))
        df = df.withColumn("gain", when(col("price_change") > 0, col("price_change")).otherwise(0))
        df = df.withColumn("loss", when(col("price_change") < 0, -col("price_change")).otherwise(0))

        window_avg = Window.orderBy("market_timestamp").rowsBetween(-(period - 1), 0)
        df = df.withColumn("avg_gain", avg(col("gain")).over(window_avg))
        df = df.withColumn("avg_loss", avg(col("loss")).over(window_avg))

        df = df.withColumn("rs", when(col("avg_loss") != 0, col("avg_gain") / col("avg_loss")).otherwise(100))
        df = df.withColumn("rsi", 100 - (100 / (1 + col("rs"))))

        # Drop temporary columns
        df = df.drop("price_change", "gain", "loss", "avg_gain", "avg_loss", "rs")
        return df

    @staticmethod
    def calculate_ema(df, column, period, output_col):
        logger.info(f"  Calcul EMA {period} pour {column}...")
        if output_col in df.columns:
            df = df.drop(output_col)

        # Approximation EMA with SMA
        window_spec = Window.orderBy("market_timestamp").rowsBetween(-(period - 1), 0)
        df = df.withColumn(output_col, avg(col(column)).over(window_spec))
        return df

    @staticmethod
    def calculate_macd(df, column="close", fast=12, slow=26, signal=9):
        logger.info(f"  Calcul MACD ({fast}, {slow}, {signal})...")

        df = TechnicalIndicatorsBatch.calculate_ema(df, column, fast, "ema_fast")
        df = TechnicalIndicatorsBatch.calculate_ema(df, column, slow, "ema_slow")

        df = df.withColumn("macd_line", col("ema_fast") - col("ema_slow"))
        df = TechnicalIndicatorsBatch.calculate_ema(df, "macd_line", signal, "macd_signal")
        df = df.withColumn("macd_histogram", col("macd_line") - col("macd_signal"))

        # Drop temporary columns
        df = df.drop("ema_fast", "ema_slow", "macd_line")
        return df

    @staticmethod
    def calculate_bollinger_bands(df, column="close", period=20, num_std=2):
        logger.info(f"  Calcul Bollinger Bands (période {period}, {num_std} std)...")
        if "bb_middle" in df.columns:
            df = df.drop("bb_middle")
        window_spec = Window.orderBy("market_timestamp").rowsBetween(-(period - 1), 0)
        df = df.withColumn("bb_middle", avg(col(column)).over(window_spec))
        df = df.withColumn("bb_std", stddev(col(column)).over(window_spec))
        df = df.withColumn("bb_upper", col("bb_middle") + (col("bb_std") * num_std))
        df = df.withColumn("bb_lower", col("bb_middle") - (col("bb_std") * num_std))
        df = df.withColumn("bb_bandwidth", when(col("bb_middle") != 0, (col("bb_upper") - col("bb_lower")) / col("bb_middle")).otherwise(0))
        df = df.drop("bb_std")
        return df

    @staticmethod
    def calculate_volatility(df, column="close", period=20):
        logger.info(f"  Calcul Volatilité {period}d...")
        window_spec = Window.orderBy("market_timestamp")
        window_vol = Window.orderBy("market_timestamp").rowsBetween(-(period - 1), 0)
        df = df.withColumn("returns", when(lag(col(column), 1).over(window_spec) != 0,
                                           (col(column) - lag(col(column), 1).over(window_spec)) / lag(col(column), 1).over(window_spec)
                                           ).otherwise(0))
        df = df.withColumn(f"volatility_{period}d", stddev(col("returns")).over(window_vol))
        df = df.drop("returns")
        return df


class BatchProcessor:
    """Traitement batch des données historiques"""

    def __init__(self):
        try:
            logger.info("🚀 Initialisation Spark Batch Processing...")
            self.spark = SparkSession.builder \
                .appName("TeslaBatchProcessing") \
                .config("spark.jars.packages", "org.mongodb.spark:mongo-spark-connector_2.12:10.3.0") \
                .config("spark.mongodb.read.connection.uri", MONGODB_URI) \
                .config("spark.mongodb.read.database", MONGODB_DATABASE) \
                .config("spark.mongodb.read.collection", MONGODB_COLLECTION_STOCK) \
                .config("spark.mongodb.write.connection.uri", MONGODB_URI) \
                .config("spark.mongodb.write.database", MONGODB_DATABASE) \
                .config("spark.mongodb.write.collection", MONGODB_COLLECTION_PROCESSED) \
                .config("spark.driver.memory", "2g") \
                .config("spark.executor.memory", "2g") \
                .getOrCreate()
            self.spark.sparkContext.setLogLevel("WARN")
            logger.info("✅ Spark Session batch créée avec succès")
        except Exception as e:
            logger.error(f"❌ Erreur initialisation Spark: {e}")
            raise

    def read_from_mongodb(self):
        try:
            logger.info(f"📥 Lecture depuis MongoDB: {MONGODB_DATABASE}.{MONGODB_COLLECTION_STOCK}")
            df = self.spark.read.format("mongodb").option("database", MONGODB_DATABASE).option("collection", MONGODB_COLLECTION_STOCK).load()
            count = df.count()
            logger.info(f"✅ {count} documents lus depuis MongoDB")
            if count == 0:
                logger.warning("⚠️  Aucune donnée trouvée dans la collection source")
                return None
            df = df.withColumn("market_timestamp_unix", unix_timestamp(col("market_timestamp")))
            df = df.orderBy("market_timestamp_unix")
            logger.info("📊 Aperçu des données:")
            df.select("ticker", "market_timestamp", "close", "volume").show(5, truncate=False)
            return df
        except Exception as e:
            logger.error(f"❌ Erreur lecture MongoDB: {e}")
            raise

    def clean_data(self, df):
        logger.info("🧹 Nettoyage des données...")
        initial_count = df.count()
        df = df.dropna(subset=["close", "open", "high", "low", "volume"])
        df = df.dropDuplicates(["market_timestamp"])
        df = df.filter((col("close") >= 1) & (col("close") <= 2000) &
                       (col("open") > 0) & (col("high") > 0) & (col("low") > 0) & (col("volume") > 0) &
                       (col("high") >= col("low")))
        final_count = df.count()
        logger.info(f"✅ Nettoyage terminé: {initial_count} → {final_count} lignes")
        return df

    def add_technical_indicators(self, df):
        logger.info("📊 Calcul des indicateurs techniques...")
        # MAs
        df = TechnicalIndicatorsBatch.calculate_sma(df, "close", 7, "ma_7")
        df = TechnicalIndicatorsBatch.calculate_sma(df, "close", 20, "ma_20")
        df = TechnicalIndicatorsBatch.calculate_sma(df, "close", 50, "ma_50")
        df = TechnicalIndicatorsBatch.calculate_sma(df, "close", 200, "ma_200")
        # RSI
        df = TechnicalIndicatorsBatch.calculate_rsi(df, "close", 14)
        # MACD
        df = TechnicalIndicatorsBatch.calculate_macd(df, "close", 12, 26, 9)
        # Bollinger Bands
        df = TechnicalIndicatorsBatch.calculate_bollinger_bands(df, "close", 20, 2)
        # Volatility
        df = TechnicalIndicatorsBatch.calculate_volatility(df, "close", 20)
        # Volume MA
        df = TechnicalIndicatorsBatch.calculate_sma(df, "volume", 20, "volume_ma_20")
        # Keep only final columns to avoid ambiguous references
        df = df.select(
            "ticker", "market_timestamp", "close",
            "ma_7", "ma_20", "ma_50", "ma_200",
            "rsi", "macd_histogram", "bb_middle",
            "volatility_20d", "volume_ma_20"
        )
        logger.info("✅ Tous les indicateurs calculés avec succès")
        return df

    def write_to_mongodb(self, df):
        try:
            logger.info(f"💾 Écriture dans MongoDB: {MONGODB_DATABASE}.{MONGODB_COLLECTION_PROCESSED}")
            if "market_timestamp_unix" in df.columns:
                df = df.drop("market_timestamp_unix")
            count = df.count()
            df.write.format("mongodb").mode("overwrite").option("database", MONGODB_DATABASE).option("collection", MONGODB_COLLECTION_PROCESSED).save()
            logger.info(f"✅ {count} documents écrits avec succès dans MongoDB")
        except Exception as e:
            logger.error(f"❌ Erreur écriture MongoDB: {e}")
            raise

    def process_and_write(self):
        try:
            logger.info("=" * 70)
            logger.info("🚀 DÉMARRAGE DU TRAITEMENT BATCH")
            logger.info("=" * 70)

            df = self.read_from_mongodb()
            if df is None or df.count() == 0:
                logger.warning("⚠️  Aucune donnée à traiter")
                return

            df = self.clean_data(df)
            if df.count() == 0:
                logger.error("❌ Aucune donnée après nettoyage!")
                return

            df = self.add_technical_indicators(df)
            logger.info("📊 Aperçu des données traitées:")
            df.show(5, truncate=False)

            self.write_to_mongodb(df)
            logger.info("=" * 70)
            logger.info("✅ TRAITEMENT BATCH TERMINÉ AVEC SUCCÈS")
            logger.info("=" * 70)

        except Exception as e:
            logger.error(f"❌ Erreur traitement batch: {e}")
            import traceback
            logger.error(traceback.format_exc())
            raise
        finally:
            self.close()

    def close(self):
        if self.spark:
            self.spark.stop()
            logger.info("✅ Spark Session fermée proprement")


def main():
    try:
        processor = BatchProcessor()
        processor.process_and_write()
    except Exception as e:
        logger.error(f"❌ Erreur fatale: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
