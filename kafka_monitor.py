"""
Dashboard de monitoring pour les flux Kafka
Affiche les statistiques en temps réel de tous les nœuds
"""

import json
from kafka import KafkaConsumer
from datetime import datetime
import threading
import time
from collections import defaultdict
import os


class KafkaMonitor:
    """Moniteur en temps réel des flux Kafka"""
    
    def __init__(self, topics):
        """
        Args:
            topics: Liste des topics à monitorer
        """
        self.topics = topics
        self.stats = {topic: {
            'total': 0,
            'anomalies': 0,
            'last_temp': 0,
            'last_vib': 0,
            'last_time': None
        } for topic in topics}
        self.running = True
    
    def consume_topic(self, topic):
        """Consomme un topic spécifique"""
        consumer = KafkaConsumer(
            topic,
            bootstrap_servers='localhost:9092',
            auto_offset_reset='latest',
            enable_auto_commit=True,
            value_deserializer=lambda x: json.loads(x.decode('utf-8'))
        )
        
        for message in consumer:
            if not self.running:
                break
            
            data = message.value
            
            # Mettre à jour les statistiques
            self.stats[topic]['total'] += 1
            if data.get('label') == 1:
                self.stats[topic]['anomalies'] += 1
            self.stats[topic]['last_temp'] = data['temperature']
            self.stats[topic]['last_vib'] = data['vibration']
            self.stats[topic]['last_time'] = datetime.fromtimestamp(data['timestamp'])
        
        consumer.close()
    
    def display_dashboard(self):
        """Affiche le dashboard en temps réel"""
        while self.running:
            # Effacer l'écran (Windows)
            os.system('cls' if os.name == 'nt' else 'clear')
            
            # En-tête
            print("\n" + "="*80)
            print(" " * 20 + "🔍 KAFKA MONITORING DASHBOARD")
            print("="*80)
            print(f"Heure: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
            print("="*80 + "\n")
            
            # Afficher les stats de chaque topic
            for topic, stats in self.stats.items():
                node_id = topic.split('-')[-1]
                total = stats['total']
                anomalies = stats['anomalies']
                anomaly_rate = (anomalies / total * 100) if total > 0 else 0
                
                print(f"📊 Node {node_id} ({topic})")
                print(f"   ├─ Messages totaux: {total}")
                print(f"   ├─ Anomalies: {anomalies} ({anomaly_rate:.1f}%)")
                print(f"   ├─ Normaux: {total - anomalies} ({100-anomaly_rate:.1f}%)")
                
                if stats['last_time']:
                    print(f"   ├─ Dernière mesure: {stats['last_time'].strftime('%H:%M:%S')}")
                    print(f"   ├─ Température: {stats['last_temp']:.2f}°C")
                    print(f"   └─ Vibration: {stats['last_vib']:.2f}")
                else:
                    print(f"   └─ Aucune donnée reçue")
                
                print()
            
            # Pied de page
            print("="*80)
            print("Appuyez sur Ctrl+C pour arrêter...")
            print("="*80)
            
            time.sleep(2)  # Rafraîchir toutes les 2 secondes
    
    def start(self):
        """Démarre le monitoring"""
        print("🚀 Démarrage du monitoring...")
        
        # Créer un thread pour chaque topic
        threads = []
        for topic in self.topics:
            thread = threading.Thread(target=self.consume_topic, args=(topic,))
            thread.daemon = True
            thread.start()
            threads.append(thread)
        
        # Démarrer l'affichage
        try:
            self.display_dashboard()
        except KeyboardInterrupt:
            print("\n\n⏹️  Arrêt du monitoring...")
            self.running = False
            
            # Attendre que tous les threads se terminent
            for thread in threads:
                thread.join(timeout=2)
            
            print("✅ Monitoring arrêté")


if __name__ == "__main__":
    # Topics à monitorer
    topics = [
        'sensor-data-node-1',
        'sensor-data-node-2',
        'sensor-data-node-3'
    ]
    
    monitor = KafkaMonitor(topics)
    monitor.start()