import json
import os
import sys
import pandas as pd
import numpy as np
import joblib
import base64
import boto3
import random 
import uuid # <--- CORRECCIÓN CLAVE: Necesario para generar caseId
from datetime import datetime
from botocore.exceptions import ClientError

# --- CONFIGURACIÓN Y CLIENTES AWS ---

# Constantes (se usan como valores por defecto si no se carga infra_config.json)
REGION = 'us-east-1'
ML_INPUT_STREAM = "FraudModelInputStream"
SNS_TOPIC_ARN = "arn:aws:sns:us-east-1:123456789012:FraudAlertsTopic" 
DYNAMODB_FRAUD_TABLE = "FraudCasesTable"

# Inicializar clientes (se reasignan después de cargar la configuración)
sns_client = None
dynamodb_client = None
kinesis_client = None 

# --- UMBRALES DE DECISIÓN ---
THRESHOLD_BLOCK = 0.85 # Bloquear transacción
THRESHOLD_REVIEW = 0.60 # Enviar a revisión

# --- RUTAS DE MODELO (Ajustadas para la simulación local) ---
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
# 1. Subir un nivel para llegar a la raíz de FraudDetectionSystem
FRAUD_SYSTEM_DIR = os.path.dirname(BASE_DIR) 
# 2. Bajar a la carpeta 03_ML_Model
ML_MODEL_DIR = os.path.join(FRAUD_SYSTEM_DIR, '03_ML_Model')

MODEL_CHAMPION_PATH = os.path.join(ML_MODEL_DIR, 'champion', 'model_v1.joblib')
MODEL_CHALLENGER_PATH = os.path.join(ML_MODEL_DIR, 'challenger', 'model_v2.joblib')

# --- MODELOS ---
champion_model = None
challenger_model = None

# --- FEATURES ---
# ESTA LISTA DEBE COINCIDIR EXACTAMENTE CON EL ENTRENAMIENTO (V1-V28 y Amount)
ML_FEATURES = [f'V{i}' for i in range(1, 29)] + ['Amount'] # 'Amount' debe ser con 'A' mayúscula

def load_models():
    """Carga los modelos Champion y Challenger para el A/B testing."""
    global champion_model, challenger_model

    # Cargar Champion
    try:
        champion_model = joblib.load(MODEL_CHAMPION_PATH)
        print("✅ Champion (v1) cargado exitosamente.")
    except Exception as e:
        print("❌ CRÍTICO: Ningún modelo disponible.")
        print(f"Error cargando Champion: {e}")
    
    # Cargar Challenger
    try:
        challenger_model = joblib.load(MODEL_CHALLENGER_PATH)
        print("✅ Challenger (v2) cargado exitosamente.")
    except Exception as e:
        print(f"Error cargando Challenger: {e}")

# Cargar los modelos al inicio del script (simula el cold start de Lambda)
load_models()


def init_aws_clients():
    """Inicializa los clientes AWS usando la configuración cargada."""
    global sns_client, dynamodb_client, kinesis_client
    
    # Cargar configuración desde infra_config.json (ruta corregida)
    global REGION, SNS_TOPIC_ARN, DYNAMODB_FRAUD_TABLE
    try:
        current_dir = os.path.dirname(os.path.abspath(__file__))
        root_dir = os.path.dirname(os.path.dirname(current_dir)) 
        config_path = os.path.join(root_dir, 'infra_config.json') 
        
        if os.path.exists(config_path):
            with open(config_path, "r") as f:
                config = json.load(f)
                REGION = config.get("AWS_REGION", REGION)
                SNS_TOPIC_ARN = config.get("SNS_TOPIC_ARN", SNS_TOPIC_ARN)
                DYNAMODB_FRAUD_TABLE = config.get("DYNAMODB_TABLE_FRAUD", DYNAMODB_FRAUD_TABLE)
    except Exception as e:
        print(f"Error al cargar la configuración de AWS: {e}")
        pass

    try:
        sns_client = boto3.client('sns', region_name=REGION)
        dynamodb_client = boto3.client('dynamodb', region_name=REGION)
        kinesis_client = boto3.client('kinesis', region_name=REGION)
    except Exception as e:
        print(f"Error al inicializar clientes de AWS: {e}")

# Inicializar clientes al inicio del script
init_aws_clients()


def get_fraud_score(df, model, model_name):
    """Calcula el score de fraude usando el modelo especificado."""
    try:
        # CORRECCIÓN 1: Filtrar el DataFrame para coincidir con las features del modelo
        df_filtered = df[ML_FEATURES] 
        
        # Validación de features antes de predecir
        if df_filtered.shape[1] != len(ML_FEATURES):
            print(f"⚠️ Error en predicción ML ({model_name}): Feature shape mismatch, expected: {len(ML_FEATURES)}, got {df_filtered.shape[1]}")
            return 0.0, "inference_error"
            
        score = model.predict_proba(df_filtered)[:, 1]
        
        return score[0], model_name
        
    except Exception as e:
        # Esto captura errores de Pandas/Numpy si el dato no es float
        print(f"⚠️ Error en predicción ML ({model_name}): {e}")
        return 0.0, "inference_error"


def make_decision(score, model_name, record):
    """Determina la acción final (BLOCK/REVIEW/ALLOW) y ejecuta la acción."""
    decision = 'ALLOW'
    
    if score >= THRESHOLD_BLOCK:
        decision = 'BLOCK'
    elif score >= THRESHOLD_REVIEW:
        decision = 'REVIEW'
        
    print(f"\n📢 Decisión: {decision} | Score: {score:.4f} | Modelo: {model_name} | TX: {record['transactionId']} (ML)")

    if decision in ['BLOCK', 'REVIEW']:
        # Grabar el caso de fraude en DynamoDB (para el Dashboard)
        write_fraud_case(record, score, decision, model_name)
        
        # Enviar alerta SNS (para casos BLOCK o REVIEW)
        send_sns_alert(record, score, decision, model_name)

    return decision

def write_fraud_case(record, score, decision, model_name):
    """Escribe el caso de fraude en la tabla DynamoDB."""
    
    # CORRECCIÓN FINAL: Generar la clave primaria requerida (caseId)
    case_id = str(uuid.uuid4())
    
    # Creamos un registro simple para el dashboard
    item = {
        # Usar caseId como clave primaria (requerida por la tabla)
        'caseId': {'S': case_id}, 
        'transactionId': {'S': record['transactionId']},
        'userId': {'S': record['userId']},
        # Usamos la feature Amount (mayúscula) para grabar
        'amount': {'N': str(record['Amount'])}, 
        'riskScore': {'N': f"{score:.4f}"},
        'decision': {'S': decision},
        'modelUsed': {'S': model_name},
        'timestamp': {'S': datetime.now().isoformat()}
    }
    
    try:
        dynamodb_client.put_item(
            TableName=DYNAMODB_FRAUD_TABLE,
            Item=item
        )
    except Exception as e:
        print(f"❌ Error al escribir en DynamoDB ({DYNAMODB_FRAUD_TABLE}): {e}")

def send_sns_alert(record, score, decision, model_name):
    """Publica una alerta a SNS."""
    
    alert_message = {
        "TransactionID": record['transactionId'],
        "UserID": record['userId'],
        "Amount": record['Amount'], # Usamos la feature Amount (mayúscula)
        "RiskScore": f"{score:.4f}",
        "Decision": decision,
        "Model": model_name
    }
    
    try:
        # CORRECCIÓN 2: Manejo de error InvalidClientTokenId de SNS
        sns_client.publish(
            TopicArn=SNS_TOPIC_ARN,
            Message=json.dumps(alert_message),
            Subject=f"🔥 ALERTA DE FRAUDE: {decision} ({score:.2f})"
        )
    except ClientError as e:
        if 'InvalidClientTokenId' in str(e):
            print(f"❌ Error SNS (InvalidClientTokenId): Ignorando para simulación local.")
        else:
            print(f"❌ Error desconocido en SNS: {e}")
    except Exception as e:
        print(f"❌ Error desconocido al publicar SNS: {e}")

# --- HANDLER PRINCIPAL DE LAMBDA ---
def lambda_handler(event, context):
    
    if not champion_model:
        print("❌ Modelos no cargados. Abortando ML.")
        return {'statusCode': 500}

    processed_count = 0
    
    for record in event['Records']:
        try:
            payload = base64.b64decode(record['kinesis']['data']).decode('utf-8')
            transaction = json.loads(payload)
            
            # 1. Preparar DataFrame para ML
            df = pd.DataFrame([transaction])
            
            # CORRECCIÓN 4: Renombrar 'amount' a 'Amount' si existe
            if 'amount' in df.columns:
                df.rename(columns={'amount': 'Amount'}, inplace=True)
            
            # A/B TESTING: 80% Champion, 20% Challenger
            if random.random() < 0.8:
                model_to_use = champion_model
                model_name = 'v1_champion'
            else:
                model_to_use = challenger_model
                model_name = 'v2_challenger'

            # 2. Obtener Score
            score, final_model_name = get_fraud_score(df, model_to_use, model_name)
            
            # 3. Tomar Decisión y Ejecutar Acciones
            make_decision(score, final_model_name, transaction)
            
            processed_count += 1
            
        except Exception as e:
            # Esto captura errores de decodificación o cualquier otro fallo dentro del bucle
            print(f"❌ Error en el handler de ML: {e}")
            
    print(f"✅ Lote procesado. {processed_count} transacciones analizadas.")
    
    return {'statusCode': 200, 'body': f'{processed_count} records processed.'}

# Este bloque es solo para pruebas locales (ya no es necesario porque usamos lambda_processor_chain.py)
if __name__ == "__main__":
    print("Este script debe ser llamado por lambda_processor_chain.py, no ejecutado directamente.")