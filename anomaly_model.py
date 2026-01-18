"""
Modèle de détection d'anomalies avec régression logistique
Utilise Stochastic Gradient Descent (SGD)
"""

import numpy as np
import json


class LogisticRegressionSGD:
    """
    Régression logistique avec SGD pour détection d'anomalies
    Features: température, vibration
    """
    
    def __init__(self, learning_rate=0.01, n_features=2):
        """
        Args:
            learning_rate: Taux d'apprentissage
            n_features: Nombre de features (2: temp, vib)
        """
        self.learning_rate = learning_rate
        self.n_features = n_features
        
        # Initialisation aléatoire des poids
        self.weights = np.random.randn(n_features) * 0.01
        self.bias = 0.0
        
        # Historique pour le monitoring
        self.losses = []
        self.iterations = 0
    
    def sigmoid(self, z):
        """Fonction sigmoïde"""
        # Clip pour éviter overflow
        z = np.clip(z, -500, 500)
        return 1 / (1 + np.exp(-z))
    
    def predict_proba(self, X):
        """
        Prédiction de probabilité
        
        Args:
            X: Features (n_samples, n_features) ou (n_features,)
        
        Returns:
            Probabilités (n_samples,) ou scalaire
        """
        if X.ndim == 1:
            z = np.dot(X, self.weights) + self.bias
        else:
            z = np.dot(X, self.weights) + self.bias
        
        return self.sigmoid(z)
    
    def predict(self, X, threshold=0.5):
        """
        Prédiction binaire
        
        Args:
            X: Features
            threshold: Seuil de décision
        
        Returns:
            Prédictions binaires (0 ou 1)
        """
        probas = self.predict_proba(X)
        return (probas >= threshold).astype(int)
    
    def compute_loss(self, X, y):
        """
        Calcule la perte (Binary Cross-Entropy)
        
        Args:
            X: Features (n_samples, n_features)
            y: Labels (n_samples,)
        
        Returns:
            Loss moyenne
        """
        m = len(y)
        probas = self.predict_proba(X)
        
        # Éviter log(0)
        epsilon = 1e-15
        probas = np.clip(probas, epsilon, 1 - epsilon)
        
        loss = -np.mean(y * np.log(probas) + (1 - y) * np.log(1 - probas))
        return loss
    
    def sgd_step(self, x, y):
        """
        Une étape de Stochastic Gradient Descent
        
        Args:
            x: Un seul exemple (n_features,)
            y: Label de cet exemple (0 ou 1)
        
        Returns:
            Loss pour cet exemple
        """
        # Forward pass
        proba = self.predict_proba(x)
        
        # Calcul de l'erreur
        error = proba - y
        
        # Gradient descent
        self.weights -= self.learning_rate * error * x
        self.bias -= self.learning_rate * error
        
        # Calculer la loss
        epsilon = 1e-15
        proba = np.clip(proba, epsilon, 1 - epsilon)
        loss = -(y * np.log(proba) + (1 - y) * np.log(1 - proba))
        
        self.iterations += 1
        self.losses.append(float(loss))
        
        return loss
    
    def mini_batch_sgd(self, X, y, batch_size=32):
        """
        Mini-batch SGD
        
        Args:
            X: Features (n_samples, n_features)
            y: Labels (n_samples,)
            batch_size: Taille du mini-batch
        
        Returns:
            Loss moyenne du batch
        """
        n_samples = len(y)
        indices = np.random.permutation(n_samples)
        
        total_loss = 0
        n_batches = 0
        
        for i in range(0, n_samples, batch_size):
            batch_indices = indices[i:i+batch_size]
            X_batch = X[batch_indices]
            y_batch = y[batch_indices]
            
            # Forward pass
            probas = self.predict_proba(X_batch)
            
            # Calcul de l'erreur moyenne
            errors = probas - y_batch
            
            # Gradient descent
            self.weights -= self.learning_rate * np.dot(X_batch.T, errors) / len(y_batch)
            self.bias -= self.learning_rate * np.mean(errors)
            
            # Loss
            epsilon = 1e-15
            probas = np.clip(probas, epsilon, 1 - epsilon)
            batch_loss = -np.mean(y_batch * np.log(probas) + (1 - y_batch) * np.log(1 - probas))
            
            total_loss += batch_loss
            n_batches += 1
            self.iterations += 1
        
        avg_loss = total_loss / n_batches
        self.losses.append(float(avg_loss))
        
        return avg_loss
    
    def get_weights(self):
        """
        Retourne les poids du modèle sous forme de dictionnaire
        
        Returns:
            Dict avec weights, bias, iterations
        """
        return {
            'weights': self.weights.tolist(),
            'bias': float(self.bias),
            'iterations': self.iterations,
            'learning_rate': self.learning_rate,
            'n_features': self.n_features
        }
    
    def set_weights(self, weights_dict):
        """
        Charge les poids depuis un dictionnaire
        
        Args:
            weights_dict: Dict avec weights, bias, etc.
        """
        self.weights = np.array(weights_dict['weights'])
        self.bias = weights_dict['bias']
        if 'iterations' in weights_dict:
            self.iterations = weights_dict['iterations']
        if 'learning_rate' in weights_dict:
            self.learning_rate = weights_dict['learning_rate']
    
    def save_model(self, filepath):
        """Sauvegarde le modèle en JSON"""
        with open(filepath, 'w') as f:
            json.dump(self.get_weights(), f, indent=2)
        print(f"✅ Modèle sauvegardé: {filepath}")
    
    def load_model(self, filepath):
        """Charge le modèle depuis JSON"""
        with open(filepath, 'r') as f:
            weights_dict = json.load(f)
        self.set_weights(weights_dict)
        print(f"✅ Modèle chargé: {filepath}")
    
    def get_stats(self):
        """Retourne les statistiques du modèle"""
        if len(self.losses) == 0:
            return {
                'iterations': self.iterations,
                'current_loss': None,
                'avg_loss_10': None,
                'weights_norm': float(np.linalg.norm(self.weights))
            }
        
        return {
            'iterations': self.iterations,
            'current_loss': float(self.losses[-1]),
            'avg_loss_10': float(np.mean(self.losses[-10:])) if len(self.losses) >= 10 else float(np.mean(self.losses)),
            'weights_norm': float(np.linalg.norm(self.weights)),
            'bias': float(self.bias)
        }


def normalize_features(temperature, vibration):
    """
    Normalise les features (Z-score normalization)
    
    Args:
        temperature: Valeur de température
        vibration: Valeur de vibration
    
    Returns:
        Array normalisé [temp_norm, vib_norm]
    """
    # Paramètres de normalisation (basés sur les données de simulation)
    temp_mean, temp_std = 25.0, 5.0
    vib_mean, vib_std = 5.0, 3.0
    
    temp_norm = (temperature - temp_mean) / temp_std
    vib_norm = (vibration - vib_mean) / vib_std
    
    return np.array([temp_norm, vib_norm])