import boto3
import json
import os
import sys
import random
import time
from datetime import datetime
from decimal import Decimal
from botocore.exceptions import ClientError

# --- CONFIGURACIÓN ---
# La tabla de perfiles debe ser la que está definida en setup_infrastructure.py
USER_PROFILE_TABLE = "UserProfileTable"
AWS_REGION = "us-east-1"
USER_IDS = [f"user_{i}" for i in range(1, 1000)]

# Intentar cargar la región real desde el config
try:
    current_dir = os.path.dirname(os.path.abspath(__file__))
    root_dir = os.path.dirname(current_dir)
    config_path = os.path.join(root_dir, 'infra_config.json')

    if os.path.exists(config_path):
        with open(config_path, "r") as f:
            config = json.load(f)
            AWS_REGION = config.get("AWS_REGION", "us-east-1")
            USER_PROFILE_TABLE = config.get("DYNAMODB_TABLE_USER", USER_PROFILE_TABLE)
except FileNotFoundError:
    print("⚠️ Alerta: infra_config.json no encontrado, usando configuración por defecto.")
    pass


# Inicializar DynamoDB Resource
try:
    dynamodb = boto3.resource('dynamodb', region_name=AWS_REGION)
    user_table = dynamodb.Table(USER_PROFILE_TABLE)
except Exception as e:
    print(f"❌ Error al inicializar DynamoDB: {e}")
    sys.exit(1)


def generate_profile(user_id):
    """Genera un perfil de usuario simulado con métricas de enriquecimiento."""
    # Convertimos los floats a Decimal para DynamoDB
    return {
        'userId': user_id,
        'riskScore': Decimal(str(round(random.uniform(0.1, 0.9), 4))), # Usamos Decimal
        'transactionCountLast30Days': random.randint(5, 500), # Entero está bien
        'avgTransactionAmount': Decimal(str(round(random.uniform(50.0, 500.0), 2))), # Usamos Decimal
        'lastUpdate': datetime.utcnow().isoformat()
    }

def load_data():
    print(f"🚀 Iniciando carga de datos en {USER_PROFILE_TABLE}...")
    start_time = time.time()
    
    # Usar put_item o put_request_batch para eficiencia
    
    with user_table.batch_writer() as batch:
        for i, user_id in enumerate(USER_IDS):
            profile = generate_profile(user_id)
            batch.put_item(Item=profile)
            
            if (i + 1) % 100 == 0:
                print(f"Cargados {i + 1} perfiles...")
                
    end_time = time.time()
    print(f"\n✅ Carga completada. Total: {len(USER_IDS)} perfiles en {end_time - start_time:.2f} segundos.")


if __name__ == "__main__":
    # Asegúrate de haber ejecutado setup_infrastructure.py para crear la tabla
    load_data()