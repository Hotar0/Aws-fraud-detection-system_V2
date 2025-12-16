import boto3
import json
import time
import random
import uuid
import os
import sys
import numpy as np
import base64 # <--- NUEVA IMPORTACIÓN
from datetime import datetime
from botocore.exceptions import ClientError

# --- Configuración ---
STREAM_NAME = "FraudTransactionStream" # <-- NOMBRE DEL STREAM KINESIS
AWS_REGION = "us-east-1" 
# Intentar cargar la región real desde el config (si existe)
try:
    current_dir = os.path.dirname(os.path.abspath(__file__))
    root_dir = os.path.dirname(current_dir)
    config_path = os.path.join(root_dir, 'infra_config.json')
    
    # Manejo de rutas para encontrar infra_config.json
    if not os.path.exists(config_path):
        config_path = os.path.join(os.path.dirname(current_dir), 'infra_config.json')
        
    if os.path.exists(config_path):
        with open(config_path, "r") as f:
            config = json.load(f)
            AWS_REGION = config.get("AWS_REGION", "us-east-1") 
except FileNotFoundError:
    print("⚠️ Alerta: infra_config.json no encontrado, usando región us-east-1 por defecto.")
    pass # Continuar con la región por defecto

# Initialize Kinesis Client
try:
    kinesis_client = boto3.client('kinesis', region_name=AWS_REGION)
    print(f"✅ Kinesis Client inicializado en {AWS_REGION}.")
except Exception as e:
    print(f"❌ Error inicializando cliente Kinesis: {e}")
    sys.exit(1)


# --- Parametros de Simulación ---
USER_IDS = [f"user_{i}" for i in range(1, 1000)]
MERCHANT_IDS = [f"merchant_{i}" for i in range(1, 200)]
NORMAL_AMOUNT_RANGE = (10.00, 150.00)
RISKY_AMOUNT_RANGE = (500.00, 3000.00) 
INITIAL_GEO_LOCATION = {"lat": (34.0, 36.0), "lon": (-118.0, -116.0)}
DRIFT_GEO_LOCATION = {"lat": (40.5, 41.0), "lon": (-74.0, -73.5)}
BASE_FRAUD_PROBABILITY = 0.15 

def generate_hybrid_transaction(user_id, amount_range, geo_location, is_drift_scenario=False):
    """Genera transacción con datos de negocio + datos ML (V1-V28)."""
    
    is_fraud = False
    if random.random() < BASE_FRAUD_PROBABILITY: 
        is_fraud = True
    if is_drift_scenario and random.random() < 0.20: 
        is_fraud = True 

    amount = round(random.uniform(*amount_range), 2)
    
    # --- ZONA CRÍTICA: AJUSTE DE MONTO EXTREMO PARA ML PURO ---
    
    if is_fraud: 
        # Multiplicamos fuertemente el monto (de 50x a 100x)
        amount_multiplier = random.uniform(50.0, 100.0) 
        amount = round(amount * amount_multiplier, 2)
        
    # ---------------------------------------------------------------------------------------------

    record = {
        "transactionId": str(uuid.uuid4()),
        "userId": user_id,
        "merchantId": random.choice(MERCHANT_IDS),
        "Amount": amount,
        "latitude": round(random.uniform(*geo_location["lat"]), 6),
        "longitude": round(random.uniform(*geo_location["lon"]), 6),
        "timestamp": datetime.utcnow().isoformat(),
        "ipAddress": f"192.168.1.{random.randint(10, 200)}",
        "is_fraud_simulation": is_fraud
    }

    # Generar V1-V28
    for i in range(1, 29):
        if is_fraud:
            # Sesgo EXTREMO de 50.0 para garantizar puntajes > 0.85 en el ML
            val = np.random.normal(loc=50.0, scale=5.0) if random.random() > 0.5 else np.random.normal(loc=-50.0, scale=5.0) 
        else:
            val = np.random.normal(loc=0.0, scale=1.0)
        record[f"V{i}"] = val
    
    return record

# --- FUNCIÓN DE ENVÍO KINESIS MODIFICADA ---
def send_batch_to_kinesis(batch_records):
    """Envía un paquete de registros a Kinesis (Alta Eficiencia), codificando el dato en Base64."""
    records = []
    for trx in batch_records:
        
        # 1. Convertir JSON a String y luego a bytes UTF-8
        json_string = json.dumps(trx)
        utf8_bytes = json_string.encode('utf-8')
        
        # 2. Codificar los bytes en Base64 (ESTA ES LA CORRECCIÓN CLAVE)
        base64_data = base64.b64encode(utf8_bytes)
        
        # Kinesis necesita una PartitionKey para routing
        records.append({
            'Data': base64_data, # <-- USAR EL DATO CODIFICADO EN BASE64
            'PartitionKey': trx['userId'] 
        })
    
    try:
        response = kinesis_client.put_records(
            Records=records,
            StreamName=STREAM_NAME
        )
        failed_count = response.get('FailedRecordCount', 0)
        if failed_count > 0:
            print(f"⚠️ Alerta: {failed_count} registros fallaron en el batch de Kinesis.")
        return True
    except ClientError as e:
        if "ResourceNotFoundException" in str(e):
            print(f"❌ Error crítico: Kinesis Stream '{STREAM_NAME}' no existe. Ejecuta setup_infrastructure.py.")
        else:
            print(f"❌ Error enviando Batch Kinesis: {e}")
        return False
    except Exception as e:
        print(f"❌ Error desconocido: {e}")
        return False


def main():
    print(f"🚀 Iniciando Generador DE ALTA VELOCIDAD (ML PURO) a KINESIS...")
    print(f"📡 Enviando a Stream: {STREAM_NAME}")
    print("----------------------------------------------------------------")

    batch_buffer = []
    total_sent = 0
    start_time = time.time()

    try:
        while True:
            elapsed_minutes = (time.time() - start_time) / 60
            is_drift = elapsed_minutes > 2 

            current_user = random.choice(USER_IDS)
            current_geo = INITIAL_GEO_LOCATION
            current_amount = NORMAL_AMOUNT_RANGE 

            if is_drift:
                current_geo = DRIFT_GEO_LOCATION
            
            trx = generate_hybrid_transaction(current_user, current_amount, current_geo, is_drift)

            batch_buffer.append(trx)

            # Enviar el lote a Kinesis
            if len(batch_buffer) == 10:
                success = send_batch_to_kinesis(batch_buffer)
                if success:
                    total_sent += 10
                    if total_sent % 100 == 0:
                        drift_status = "[DRIFT]" if is_drift else "[NORMAL]"
                        rate = total_sent / ((time.time() - start_time) / 60)
                        
                        print(f"⚡ Enviadas: {total_sent} | Tasa: {rate:.0f} tx/min | {drift_status}")
                        
                batch_buffer = []
                time.sleep(0.4) 

    except KeyboardInterrupt:
        print("\n🛑 Generador detenido.")
        
if __name__ == "__main__":
    main()