"""
Script de test pour consommer et vérifier les données Kafka
"""

import json
from kafka import KafkaConsumer
import argparse
from datetime import datetime


def test_kafka_consumer(topic, max_messages=20):
    """
    Consomme et affiche les messages d'un topic Kafka
    
    Args:
        topic: Nom du topic à consommer
        max_messages: Nombre maximum de messages à afficher
    """
    print(f"\n{'='*70}")
    print(f"🔍 Test de consommation Kafka")
    print(f"📊 Topic: {topic}")
    print(f"📝 Affichage de {max_messages} messages max")
    print(f"{'='*70}\n")
    
    try:
        # Créer le consommateur
        consumer = KafkaConsumer(
            topic,
            bootstrap_servers='localhost:9092',
            auto_offset_reset='latest',  # Lire les nouveaux messages
            enable_auto_commit=True,
            value_deserializer=lambda x: json.loads(x.decode('utf-8'))
        )
        
        print(f"✅ Connecté au topic '{topic}'")
        print(f"⏳ En attente de messages... (Ctrl+C pour arrêter)\n")
        
        # Statistiques
        count = 0
        anomaly_count = 0
        
        for message in consumer:
            data = message.value
            count += 1
            
            # Vérifier si c'est une anomalie
            if data.get('label') == 1:
                anomaly_count += 1
                status = "⚠️ ANOMALIE"
            else:
                status = "✅ Normal"
            
            # Afficher le message
            timestamp = datetime.fromtimestamp(data['timestamp']).strftime('%H:%M:%S')
            print(f"[{count:3d}] {timestamp} | {data['sensor_id']:10s} | "
                  f"T: {data['temperature']:6.2f}°C | "
                  f"V: {data['vibration']:6.2f} | {status}")
            
            # Arrêter après max_messages
            if count >= max_messages:
                break
        
        # Afficher le résumé
        print(f"\n{'='*70}")
        print(f"📊 Résumé:")
        print(f"   Total messages: {count}")
        print(f"   Anomalies: {anomaly_count} ({anomaly_count/count*100:.1f}%)")
        print(f"   Normaux: {count - anomaly_count} ({(count-anomaly_count)/count*100:.1f}%)")
        print(f"{'='*70}\n")
        
    except KeyboardInterrupt:
        print("\n⏹️  Arrêt du consommateur")
    except Exception as e:
        print(f"❌ Erreur: {e}")
    finally:
        consumer.close()
        print("✅ Consommateur fermé")


def list_topics():
    """Liste tous les topics disponibles"""
    from kafka import KafkaAdminClient
    
    print("\n📋 Topics Kafka disponibles:")
    print("-" * 40)
    
    try:
        admin = KafkaAdminClient(bootstrap_servers='localhost:9092')
        topics = admin.list_topics()
        
        for topic in sorted(topics):
            if not topic.startswith('__'):  # Exclure les topics internes
                print(f"  • {topic}")
        
        admin.close()
        print("-" * 40 + "\n")
    except Exception as e:
        print(f"❌ Erreur: {e}\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description='Test de consommation Kafka')
    parser.add_argument('--topic', type=str, default='sensor-data-node-1',
                        help='Topic à consommer')
    parser.add_argument('--max', type=int, default=20,
                        help='Nombre max de messages')
    parser.add_argument('--list', action='store_true',
                        help='Lister les topics disponibles')
    
    args = parser.parse_args()
    
    if args.list:
        list_topics()
    else:
        test_kafka_consumer(args.topic, args.max)