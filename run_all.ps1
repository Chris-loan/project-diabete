# -----------------------------
# Script COMPLET & STABLE
# Kafka + ZooKeeper + Spark Streaming (Windows FIX)
# -----------------------------

Write-Host "======================================"
Write-Host " Lancement Kafka + Spark Streaming ML "
Write-Host "======================================`n"

# ===============================
# VARIABLES
# ===============================
$HADOOP_HOME = "C:\hadoop"
$SPARK_HOME  = "C:\spark-3.3.2-bin-hadoop3"
$KAFKA_HOME  = "C:\kafka\kafka"
$SCRIPT_PATH = "C:\pro\spark_streaming_ml.py"

# ===============================
# ENV WINDOWS
# ===============================
$env:HADOOP_HOME = $HADOOP_HOME
$env:PATH = "$HADOOP_HOME\bin;$env:PATH"

# ===============================
# TEST WINUTILS
# ===============================
Write-Host " Vérification de winutils..."
try {
    winutils.exe ls C:\ | Out-Null
    Write-Host " winutils OK"
} catch {
    Write-Error " winutils.exe introuvable ou non fonctionnel"
    exit
}

# ===============================
# DOSSIERS SPARK (PAS DE CHMOD)
# ===============================
$dirs = @(
    "C:\tmp",
    "C:\tmp\spark-temp",
    "C:\tmp\spark-checkpoint-medical",
    "C:\tmp\spark-warehouse"
)

foreach ($dir in $dirs) {
    if (!(Test-Path $dir)) {
        New-Item -ItemType Directory -Path $dir | Out-Null
    }
}

# ===============================
# ZOOKEEPER
# ===============================
Write-Host " Démarrage ZooKeeper..."
Start-Process -NoNewWindow `
  -FilePath "$KAFKA_HOME\bin\windows\zookeeper-server-start.bat" `
  -ArgumentList "$KAFKA_HOME\config\zookeeper.properties"

Start-Sleep -Seconds 10

# ===============================
# KAFKA
# ===============================
Write-Host " Démarrage Kafka..."
Start-Process -NoNewWindow `
  -FilePath "$KAFKA_HOME\bin\windows\kafka-server-start.bat" `
  -ArgumentList "$KAFKA_HOME\config\server.properties"

Start-Sleep -Seconds 15

# ===============================
# SPARK STREAMING (ANTI NativeIO)
# ===============================
Write-Host " Démarrage Spark Streaming..."

Start-Process -NoNewWindow `
  -FilePath "$SPARK_HOME\bin\spark-submit.cmd" `
  -ArgumentList @(
    "--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.2",
    "--conf spark.hadoop.io.native.lib.available=false",
    "--conf spark.hadoop.fs.file.impl=org.apache.hadoop.fs.LocalFileSystem",
    "--conf spark.hadoop.fs.AbstractFileSystem.file.impl=org.apache.hadoop.fs.local.LocalFs",
    $SCRIPT_PATH
  )

Write-Host "`n Tous les services sont lancés."
Write-Host " Lance maintenant kafka_producer.py dans un autre terminal."
