import boto3
import json
import time
import joblib
import os
import sys
import uuid
from decimal import Decimal
from datetime import datetime
from botocore.exceptions import ClientError

# --- CONFIGURACIÓN DINÁMICA DE RUTAS ---
CURRENT_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = os.path.dirname(CURRENT_DIR)
MODEL_DIR = os.path.join(PROJECT_ROOT, '03_ML_Model')

# Rutas de los modelos
CHAMPION_PATH = os.path.join(MODEL_DIR, 'champion', 'model_v1.joblib')

# Ruta de configuración (infra_config.json)
REPO_ROOT = os.path.dirname(PROJECT_ROOT)
CONFIG_PATH = os.path.join(REPO_ROOT, 'infra_config.json')

# --- CARGAR CONFIGURACIÓN AWS ---
try:
    if not os.path.exists(CONFIG_PATH):
        # Fallback para buscar un nivel más arriba si el path inicial falla
        CONFIG_PATH = os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(CURRENT_DIR))), 'infra_config.json')
    
    if not os.path.exists(CONFIG_PATH):
        CONFIG_PATH = "infra_config.json" # Fallback local
        
    with open(CONFIG_PATH, 'r') as f:
        config = json.load(f)
        QUEUE_URL = config['QUEUE_URL']
        REGION = config['AWS_REGION']
        TABLE_CASES = config['DYNAMODB_TABLE_CASES']

        # --- PARÁMETROS DEL FLUJO DE DECISIÓN ---
        REVIEW_QUEUE_URL = config['REVIEW_QUEUE_URL']
        SNS_TOPIC_ARN = config['SNS_TOPIC_ARN']

except Exception as e:
    print(f"⚠️ Alerta: No se pudo cargar infra_config.json. Usando valores manuales/defecto.")
    QUEUE_URL = "https://sqs.us-east-1.amazonaws.com/REEMPLAZAR_SI_FALLA"
    REGION = "us-east-1"
    TABLE_CASES = "FraudCasesTable"
    REVIEW_QUEUE_URL = "https://sqs.us-east-1.amazonaws.com/REEMPLAZAR_SI_FALLA_REVIEW"
    SNS_TOPIC_ARN = "arn:aws:sns:us-east-1:000000000000:REEMPLAZAR_SI_FALLA_SNS"


# --- INICIALIZAR CLIENTES AWS ---
sqs = boto3.client('sqs', region_name=REGION)
dynamodb = boto3.resource('dynamodb', region_name=REGION)
table_cases = dynamodb.Table(TABLE_CASES)
cloudwatch = boto3.client('cloudwatch', region_name=REGION)
sns = boto3.client('sns', region_name=REGION)

# --- CARGAR MODELO ML ---
print(f"🔄 Cargando Modelo Champion desde: {CHAMPION_PATH}")
try:
    model = joblib.load(CHAMPION_PATH)
    print("✅ Modelo cargado exitosamente.")
except Exception as e:
    print(f"❌ Error crítico cargando modelo: {e}")
    print("   Asegúrate de haber ejecutado 'train_models.py' en la carpeta 03.")
    sys.exit(1)

def send_metric(name, value, unit='Count'):
    try:
        cloudwatch.put_metric_data(
            Namespace='FraudDetectionSystem',
            MetricData=[{
                'MetricName': name,
                'Value': value,
                'Unit': unit,
                'Timestamp': datetime.utcnow()
            }]
        )
    except Exception as e:
        print(f"⚠️ Error enviando métrica: {e}")


# --- FUNCIÓN AUXILIAR PARA GUARDAR CASOS DE FRAUDE EN DYNAMODB ---
def save_fraud_case(transaction, score, reason):
    """Guarda una transacción en la tabla FraudCasesTable de DynamoDB."""
    try:
        table_cases.put_item(Item={
            'caseId': str(uuid.uuid4()),
            'transactionId': transaction.get('transactionId'),
            'userId': transaction.get('userId'),
            'fraudScore': str(score),
            'reason': reason,
            'timestamp': datetime.utcnow().isoformat(),
            'amount': str(transaction.get('amount')),
            'merchantId': transaction.get('merchantId', 'UNKNOWN')
        })
    except Exception as db_e:
        print(f"   ❌ Error guardando en DynamoDB: {db_e}")


# --- MOTOR DE REGLAS DE NEGOCIO (ELIMINADO) ---
# La funcionalidad de check_business_rules ha sido removida
# para que todas las transacciones pasen directamente al ML.
def check_business_rules(transaction):
    """Siempre retorna False, para que el ML se encargue de TODAS las transacciones."""
    return False, None


# --- REQ 3: PREDICCIÓN CON ML ---
def predict_fraud_ml(transaction):
    """
    Prepara los datos V1-V28 y Amount para el modelo entrenado.
    """
    try:
        features = []
        for i in range(1, 29):
            val = transaction.get(f'V{i}', 0.0)
            features.append(val)
        
        # Agregamos Amount al final
        features.append(float(transaction.get('amount', 0)))
        
        input_data = [features] 
        probability = model.predict_proba(input_data)[0][1]
        
        return probability
    except Exception as e:
        print(f"⚠️ Error en predicción ML: {e}")
        return 0.0

# --- LÓGICA DE PROCESAMIENTO ---
def process_message(message):
    try:
        body = json.loads(message['Body'])
        
        tx_id = body.get('transactionId')
        user_id = body.get('userId')
        amount = body.get('amount')
        
        print(f"⚡ Procesando {tx_id[:8]}... (${amount})", end="\r")

        # 1. Ejecutar Reglas de Negocio (Ahora siempre es False)
        is_hard_block, hard_reason = check_business_rules(body)
        
        # 2. Ejecutar ML (Ahora todas las transacciones van aquí)
        fraud_score = predict_fraud_ml(body)
        
        
        # --- LÓGICA DE DECISIÓN MULTI-UMBRAL (Solo ML) ---
        
        THRESHOLD_BLOCK = 0.85 # Bloqueo automático (BLOCK)
        THRESHOLD_REVIEW = 0.60 # Necesita revisión manual (REVIEW)
        
        action = "ALLOW"
        reason = "LEGITIMATE"
        
        if fraud_score >= THRESHOLD_BLOCK:
            action = "BLOCK"
            reason = "ML_BLOCK_HIGH_RISK"
        elif fraud_score >= THRESHOLD_REVIEW:
            action = "REVIEW"
            reason = "ML_REVIEW_MEDIUM_RISK"
        
        
        # 3. Acción basada en la decisión (SNS, SQS, DynamoDB)
        
        print(f"\n📢 Decisión: {action} | Score: {fraud_score:.4f} | TX: {tx_id[:8]}")
        
        
        if action == "ALLOW" or action == "BLOCK":
            # Usar SNS para decisiones inmediatas (Allow/Block)
            try:
                sns.publish(
                    TopicArn=SNS_TOPIC_ARN,
                    Message=json.dumps({'default': f"{action}:{tx_id}:{user_id}", 'transaction': body}),
                    Subject=f"Fraud Decision: {action}"
                )
                print(f"   ✅ Publicado en SNS: {action}")
            except Exception as sns_e:
                print(f"   ❌ Error publicando en SNS: {sns_e}")
            
            # Persistir en DynamoDB solo si es BLOCK
            if action == "BLOCK":
                save_fraud_case(body, fraud_score, reason)

        elif action == "REVIEW":
            # Usar SQS de Revisión para el flujo humano
            try:
                sqs.send_message(
                    QueueUrl=REVIEW_QUEUE_URL,
                    MessageBody=json.dumps(body)
                )
                print("   ✅ Enviado a SQS Review Queue")
            except Exception as sqs_e:
                print(f"   ❌ Error enviando a SQS Review: {sqs_e}")
                
            # Persistir el caso de revisión en DynamoDB
            save_fraud_case(body, fraud_score, reason)


    except Exception as e:
        print(f"\n❌ Error procesando mensaje corrupto: {e}")

def main():
    print("\n" + "="*50)
    print("🎧  SERVICIO DE DETECCIÓN DE FRAUDE (ML PURO)")
    print(f"📡  Escuchando Transacciones (Ingesta): {QUEUE_URL}")
    print(f"📧  Usando SNS (Decisión) y SQS (Revisión): {SNS_TOPIC_ARN} / {REVIEW_QUEUE_URL}")
    print("="*50 + "\n")

    while True:
        try:
            # Long Polling eficiente
            response = sqs.receive_message(
                QueueUrl=QUEUE_URL,
                MaxNumberOfMessages=10, 
                WaitTimeSeconds=10       
            )

            if 'Messages' in response:
                messages = response['Messages']
                for msg in messages:
                    process_message(msg)
                    
                    # Confirmar procesado (Borrar de la cola)
                    sqs.delete_message(
                        QueueUrl=QUEUE_URL,
                        ReceiptHandle=msg['ReceiptHandle']
                    )
            else:
                pass

        except ClientError as e:
            print(f"⚠️ Error de conexión AWS: {e}")
            time.sleep(5)
        except KeyboardInterrupt:
            print("\n🛑 Servicio detenido por el usuario.")
            break

if __name__ == "__main__":
    main()