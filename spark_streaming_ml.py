from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, DoubleType, IntegerType
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.classification import LogisticRegressionModel
import os

# ===== Windows config =====
os.environ["HADOOP_HOME"] = "C:\\hadoop"
os.environ["PATH"] += os.pathsep + "C:\\hadoop\\bin"

# ===== Spark session =====
spark = SparkSession.builder \
    .appName("MedicalPredictionStreaming") \
    .config("spark.sql.warehouse.dir", "C:\\tmp\\spark-warehouse") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# ===== Schema Kafka =====
schema = StructType([
    StructField("Pregnancies", IntegerType()),
    StructField("Glucose", DoubleType()),
    StructField("BloodPressure", DoubleType()),
    StructField("SkinThickness", DoubleType()),
    StructField("Insulin", DoubleType()),
    StructField("BMI", DoubleType()),
    StructField("DiabetesPedigreeFunction", DoubleType()),
    StructField("Age", IntegerType()),
    StructField("Outcome", IntegerType())
])

# ===== Lire flux Kafka =====
df_kafka = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "medical_data") \
    .option("startingOffsets", "earliest") \
    .load()

# ===== JSON → colonnes =====
json_df = df_kafka.select(from_json(col("value").cast("string"), schema).alias("data")).select("data.*")
json_df = json_df.dropna()

# ===== Features =====
assembler = VectorAssembler(
    inputCols=["Pregnancies","Glucose","BloodPressure","SkinThickness","Insulin","BMI","DiabetesPedigreeFunction","Age"],
    outputCol="features"
)

features_df = assembler.transform(json_df).select("features", "Outcome")

# ===== Charger modèle déjà entraîné =====
model = LogisticRegressionModel.load("C:/pro/lr_model")

# ===== Fonction pour prédictions par batch =====
def predict_batch(batch_df, batch_id):
    if batch_df.count() > 0:
        predictions = model.transform(batch_df)
        print(f"\n📊 Batch {batch_id}")
        predictions.select("Outcome","prediction").show(truncate=False)

# ===== Streaming =====
query = features_df.writeStream \
    .outputMode("append") \
    .foreachBatch(predict_batch) \
    .start()

query.awaitTermination()
