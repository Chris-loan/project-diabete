from pyspark.sql import SparkSession
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.classification import LogisticRegression
from pyspark.sql.types import StructType, StructField, IntegerType, DoubleType
import pandas as pd

# Spark session
spark = SparkSession.builder.appName("TrainModel").getOrCreate()

# Lire CSV
df = pd.read_csv("C:/pro/diabetes.csv")

# Définir le schéma pour éviter les erreurs Pandas -> Spark
schema_csv = StructType([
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

spark_df = spark.createDataFrame(df, schema=schema_csv)

# Features
assembler = VectorAssembler(
    inputCols=["Pregnancies","Glucose","BloodPressure","SkinThickness","Insulin","BMI","DiabetesPedigreeFunction","Age"],
    outputCol="features"
)
features_df = assembler.transform(spark_df).select("features","Outcome")

# Entraîner LogisticRegression
lr = LogisticRegression(featuresCol="features", labelCol="Outcome")
model = lr.fit(features_df)

# Sauvegarder le modèle PySpark
model.save("C:/pro/lr_model")
print("✅ Modèle sauvegardé dans C:/pro/lr_model")
