import json
import time
import pandas as pd
from kafka import KafkaProducer

# Charger le dataset
df = pd.read_csv("diabetes.csv")

# Remplacer les valeurs manquantes par 0 (ou une valeur par défaut)
df.fillna(0, inplace=True)

# Kafka Producer
producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

topic = "medical_data"

print("📤 Envoi des données vers Kafka...")

for i, row in df.iterrows():
    # Construire le dictionnaire patient
    patient = {
        "Pregnancies": int(row["Pregnancies"]),
        "Glucose": float(row["Glucose"]),
        "BloodPressure": float(row["BloodPressure"]),
        "SkinThickness": float(row["SkinThickness"]),
        "Insulin": float(row["Insulin"]),
        "BMI": float(row["BMI"]),
        "DiabetesPedigreeFunction": float(row["DiabetesPedigreeFunction"]),
        "Age": int(row["Age"]),
        "Outcome": int(row["Outcome"])
    }

    # Envoyer le message
    producer.send(topic, value=patient)
    print(f"✔ Patient {i+1} envoyé :", patient)

    # Flush tous les 10 messages pour éviter de saturer la mémoire
    if (i + 1) % 10 == 0:
        producer.flush()

    time.sleep(1)  # simulation temps réel

# Flush final et fermeture
producer.flush()
producer.close()
print("✅ Tous les patients ont été envoyés.")
