import os

# 1️⃣ Chemin vers Java
os.environ["JAVA_HOME"] = r"C:\Program Files\Java\jdk1.8.0_66"

# 2️⃣ Chemin vers Hadoop + winutils.exe
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PATH"] += os.pathsep + r"C:\hadoop\bin"

# 3️⃣ Ensuite seulement PySpark
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("TestSpark").getOrCreate()
print("✅ SparkSession OK")
