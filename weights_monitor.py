"""
Moniteur pour visualiser les poids publiés par les nœuds Fog
"""

import json
from kafka import KafkaConsumer
from datetime import datetime
import os
import time


class WeightsMonitor:
    """Moniteur des poids publiés sur le topic model-weights"""
    
    def __init__(self):
        self.consumer = KafkaConsumer(
            'model-weights',
            bootstrap_servers='localhost:9092',
            auto_offset_reset='latest',
            enable_auto_commit=True,
            value_deserializer=lambda x: json.loads(x.decode('utf-8'))
        )
        
        # Stocker les derniers poids de chaque nœud
        self.latest_weights = {}
        self.update_count = {}
    
    def display_weights_info(self, data):
        """Affiche les informations d'un message de poids"""
        node_id = data['node_id']
        timestamp = datetime.fromtimestamp(data['timestamp'])
        weights = data['weights']
        stats = data['stats']
        samples = data['samples_processed']
        
        # Mettre à jour le compteur
        if node_id not in self.update_count:
            self.update_count[node_id] = 0
        self.update_count[node_id] += 1
        
        # Stocker les derniers poids
        self.latest_weights[node_id] = data
        
        # Afficher
        print(f"\n{'='*70}")
        print(f"📦 Poids reçus - Nœud {node_id}")
        print(f"{'='*70}")
        print(f"⏰ Timestamp: {timestamp.strftime('%Y-%m-%d %H:%M:%S')}")
        print(f"📊 Samples traités: {samples}")
        print(f"🔄 Mise à jour n°: {self.update_count[node_id]}")
        print(f"\n📈 Statistiques du modèle:")
        print(f"   ├─ Itérations: {stats['iterations']}")
        print(f"   ├─ Loss actuelle: {stats['current_loss']:.6f}")
        print(f"   ├─ Loss moyenne (10): {stats['avg_loss_10']:.6f}")
        print(f"   ├─ Norme des poids: {stats['weights_norm']:.6f}")
        print(f"   └─ Bias: {stats['bias']:.6f}")
        print(f"\n⚖️  Poids du modèle:")
        print(f"   ├─ w[0] (température): {weights['weights'][0]:.6f}")
        print(f"   └─ w[1] (vibration): {weights['weights'][1]:.6f}")
        print(f"{'='*70}")
    
    def display_summary(self):
        """Affiche un résumé de tous les nœuds"""
        os.system('cls' if os.name == 'nt' else 'clear')
        
        print("\n" + "="*80)
        print(" " * 25 + "📊 RÉSUMÉ DES POIDS")
        print("="*80)
        print(f"Heure: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
        print("="*80 + "\n")
        
        if not self.latest_weights:
            print("⏳ En attente des premiers poids...\n")
            return
        
        for node_id in sorted(self.latest_weights.keys()):
            data = self.latest_weights[node_id]
            stats = data['stats']
            weights = data['weights']
            
            print(f"🌫️  Nœud {node_id}")
            print(f"   ├─ Mises à jour: {self.update_count[node_id]}")
            print(f"   ├─ Samples: {data['samples_processed']}")
            print(f"   ├─ Loss: {stats['current_loss']:.6f}")
            print(f"   ├─ w[0]: {weights['weights'][0]:+.4f}")
            print(f"   ├─ w[1]: {weights['weights'][1]:+.4f}")
            print(f"   └─ bias: {weights['bias']:+.4f}")
            print()
        
        print("="*80)
        print("Appuyez sur Ctrl+C pour arrêter...")
        print("="*80)
    
    def start_live_monitor(self):
        """Démarre le monitoring en temps réel"""
        print("\n🚀 Démarrage du monitoring des poids...\n")
        print("📡 Topic: model-weights")
        print("⏳ En attente de messages...\n")
        
        try:
            for message in self.consumer:
                data = message.value
                self.display_weights_info(data)
        
        except KeyboardInterrupt:
            print("\n\n⏹️  Arrêt du monitoring")
            self.display_final_summary()
    
    def start_summary_monitor(self):
        """Démarre le monitoring avec résumé actualisé"""
        print("\n🚀 Démarrage du monitoring avec résumé...\n")
        
        import threading
        
        def consume_messages():
            for message in self.consumer:
                data = message.value
                node_id = data['node_id']
                
                if node_id not in self.update_count:
                    self.update_count[node_id] = 0
                self.update_count[node_id] += 1
                
                self.latest_weights[node_id] = data
        
        # Thread pour consommer les messages
        thread = threading.Thread(target=consume_messages, daemon=True)
        thread.start()
        
        try:
            while True:
                self.display_summary()
                time.sleep(3)  # Rafraîchir toutes les 3 secondes
        
        except KeyboardInterrupt:
            print("\n\n⏹️  Arrêt du monitoring")
            self.display_final_summary()
    
    def display_final_summary(self):
        """Affiche le résumé final"""
        print(f"\n{'='*80}")
        print(" " * 25 + "📊 RÉSUMÉ FINAL")
        print("="*80 + "\n")
        
        for node_id in sorted(self.latest_weights.keys()):
            data = self.latest_weights[node_id]
            stats = data['stats']
            
            print(f"Nœud {node_id}:")
            print(f"  - Total de mises à jour: {self.update_count[node_id]}")
            print(f"  - Samples traités: {data['samples_processed']}")
            print(f"  - Loss finale: {stats['current_loss']:.6f}")
            print()
        
        print("="*80 + "\n")
        
        self.consumer.close()


if __name__ == "__main__":
    import argparse
    
    parser = argparse.ArgumentParser(description='Moniteur des poids publiés')
    parser.add_argument('--mode', type=str, default='live',
                        choices=['live', 'summary'],
                        help='Mode d\'affichage (live ou summary)')
    
    args = parser.parse_args()
    
    monitor = WeightsMonitor()
    
    if args.mode == 'live':
        monitor.start_live_monitor()
    else:
        monitor.start_summary_monitor()