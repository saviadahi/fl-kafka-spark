import sys
print("=== Test de l'installation ===\n")

# Test Python
print(f"✅ Python version: {sys.version}")

# Test packages
try:
    import pyspark
    print(f"✅ PySpark version: {pyspark.__version__}")
except ImportError:
    print("❌ PySpark non installé")

try:
    import kafka
    print(f"✅ Kafka-Python installé")
except ImportError:
    print("❌ Kafka-Python non installé")

try:
    import pandas as pd
    print(f"✅ Pandas version: {pd.__version__}")
except ImportError:
    print("❌ Pandas non installé")

try:
    import numpy as np
    print(f"✅ NumPy version: {np.__version__}")
except ImportError:
    print("❌ NumPy non installé")

# Test connexion Kafka
try:
    from kafka import KafkaProducer
    producer = KafkaProducer(bootstrap_servers='localhost:9092')
    producer.close()
    print("✅ Connexion Kafka réussie")
except Exception as e:
    print(f"❌ Connexion Kafka échouée: {e}")

print("\n=== Test terminé ===")