from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError
import time

def create_kafka_topics():
    """Crée les topics Kafka nécessaires pour le projet"""
    
    # Attendre que Kafka soit prêt
    print("Attente du démarrage de Kafka...")
    time.sleep(10)
    
    # Connexion à l'admin client
    admin_client = KafkaAdminClient(
        bootstrap_servers='localhost:9092',
        client_id='topic_creator'
    )
    
    # Définir les topics
    topics = [
        NewTopic(name='sensor-data-node-1', num_partitions=1, replication_factor=1),
        NewTopic(name='sensor-data-node-2', num_partitions=1, replication_factor=1),
        NewTopic(name='sensor-data-node-3', num_partitions=1, replication_factor=1),
        NewTopic(name='model-weights', num_partitions=1, replication_factor=1),
        NewTopic(name='global-model', num_partitions=1, replication_factor=1)
    ]
    
    # Créer les topics
    try:
        admin_client.create_topics(new_topics=topics, validate_only=False)
        print("✅ Topics créés avec succès:")
        for topic in topics:
            print(f"   - {topic.name}")
    except TopicAlreadyExistsError:
        print("⚠️ Certains topics existent déjà")
    except Exception as e:
        print(f"❌ Erreur lors de la création des topics: {e}")
    finally:
        admin_client.close()

if __name__ == "__main__":
    create_kafka_topics()