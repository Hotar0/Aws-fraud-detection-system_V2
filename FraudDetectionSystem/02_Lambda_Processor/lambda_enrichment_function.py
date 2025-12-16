import json
import os
import sys
import boto3
import base64
import uuid 
from datetime import datetime
from botocore.exceptions import ClientError
from decimal import Decimal

# --- REGLA DE NEGOCIO ---
MAX_AMOUNT_RULE = 10000.00 # Límite de monto: cualquier cosa superior se bloquea

# --- CONFIGURACIÓN Y CLIENTES AWS ---
REGION = 'us-east-1'
KINESIS_NEXT_STREAM = "FraudModelInputStream"
DYNAMODB_USER_TABLE = "UserProfileTable"
DYNAMODB_FRAUD_TABLE = "FraudCasesTable" 

# Inicializar clientes
kinesis_client = None
dynamodb_resource = None 
dynamodb_client = None

def init_aws_clients():
    """Inicializa los clientes AWS usando la configuración cargada."""
    global kinesis_client, dynamodb_resource, dynamodb_client
    global REGION, KINESIS_NEXT_STREAM, DYNAMODB_USER_TABLE, DYNAMODB_FRAUD_TABLE

    try:
        current_dir = os.path.dirname(os.path.abspath(__file__))
        # Subir dos niveles para llegar a la raíz donde está infra_config.json
        root_dir = os.path.dirname(os.path.dirname(current_dir)) 
        config_path = os.path.join(root_dir, 'infra_config.json') 
        
        if os.path.exists(config_path):
            with open(config_path, "r") as f:
                config = json.load(f)
                REGION = config.get("AWS_REGION", REGION)
                KINESIS_NEXT_STREAM = config.get("KINESIS_STREAM_ML_INPUT", KINESIS_NEXT_STREAM)
                DYNAMODB_USER_TABLE = config.get("DYNAMODB_TABLE_PROFILE", DYNAMODB_USER_TABLE)
                DYNAMODB_FRAUD_TABLE = config.get("DYNAMODB_TABLE_CASES", DYNAMODB_FRAUD_TABLE)

    except Exception as e:
        print(f"Error al cargar la configuración de AWS: {e}")
        pass

    try:
        kinesis_client = boto3.client('kinesis', region_name=REGION)
        dynamodb_resource = boto3.resource('dynamodb', region_name=REGION)
        # Cliente de bajo nivel para PutItem
        dynamodb_client = boto3.client('dynamodb', region_name=REGION) 
    except Exception as e:
        print(f"Error al inicializar clientes de AWS: {e}")

init_aws_clients()


# --- FUNCIÓN DE UTILIDAD PARA REGLAS DURAS ---

def write_fraud_case(record, score, decision, model_name):
    """Escribe el caso de fraude en la tabla DynamoDB."""
    
    # Generar la clave primaria requerida (caseId)
    case_id = str(uuid.uuid4())
    
    # Manejar ambas capitalizaciones ('Amount' o 'amount')
    amount_value = record.get('Amount', record.get('amount', 0.0))
    
    # Creamos un registro simple para el dashboard
    item = {
        'caseId': {'S': case_id}, 
        'transactionId': {'S': record['transactionId']},
        'userId': {'S': record['userId']},
        # CORRECCIÓN DE TIPADO: Usar 'N' (Number) y convertir a string
        'amount': {'N': str(amount_value)}, 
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
        # Esto capturará y registrará el error de credenciales o tipado, pero no detendrá el flujo principal.
        print(f"❌ Error al escribir en DynamoDB ({DYNAMODB_FRAUD_TABLE}) desde Enrichment: {e}")


# --- FUNCIÓN PRINCIPAL DE ENRIQUECIMIENTO ---

def get_user_profile(user_id):
    """Obtiene el perfil del usuario de DynamoDB."""
    try:
        table = dynamodb_resource.Table(DYNAMODB_USER_TABLE)
        response = table.get_item(Key={'userId': user_id})
        return response.get('Item')
    except Exception as e:
        print(f"⚠️ Alerta: Error leyendo perfil de usuario {user_id}: {e}")
        return None

def update_user_profile(user_id, amount):
    """Actualiza el historial transaccional del usuario."""
    try:
        table = dynamodb_resource.Table(DYNAMODB_USER_TABLE)
        
        # Incrementa el conteo y suma el monto de la transacción
        table.update_item(
            Key={'userId': user_id},
            UpdateExpression="ADD total_tx_count :inc, total_amount :amt",
            ExpressionAttributeValues={
                ':inc': Decimal(1),
                ':amt': Decimal(str(amount))
            },
            ReturnValues="UPDATED_NEW"
        )
    except Exception as e:
        print(f"⚠️ Alerta: Error actualizando perfil de usuario {user_id}: {e}")

def send_to_next_kinesis_stream(record):
    """Envía el registro enriquecido al Stream de entrada del modelo ML."""
    try:
        # Kinesis necesita el dato en Base64
        data_bytes = json.dumps(record).encode('utf-8')
        base64_data = base64.b64encode(data_bytes)
        
        kinesis_client.put_record(
            StreamName=KINESIS_NEXT_STREAM,
            Data=base64_data,
            PartitionKey=record['userId']
        )
        return True
    except ClientError as e:
        if "ResourceNotFoundException" in str(e):
            print(f"❌ Error crítico: Kinesis Stream '{KINESIS_NEXT_STREAM}' no existe.")
        else:
            print(f"❌ Error enviando a Kinesis ML: {e}")
        return False


def handle_enrichment(transaction):
    """Aplica enriquecimiento y reglas de negocio."""
    
    user_id = transaction['userId']
    
    # Manejamos ambas capitalizaciones para robustez
    amount = transaction.get('Amount', transaction.get('amount')) 

    if amount is None:
        print("❌ Transacción sin campo 'amount'/'Amount'. Descartada.")
        return

    # --- REGLA DURA DE NEGOCIO: LÍMITE DE MONTO ---
    if amount > MAX_AMOUNT_RULE:
        # Aseguramos que el campo 'Amount' (mayúscula) exista para la función write_fraud_case
        transaction['Amount'] = amount 
        transaction['risk_score'] = 1.0 
        transaction['decision'] = 'BLOCK'
        transaction['reason'] = f'Rule: Amount exceeds {MAX_AMOUNT_RULE}'
        
        write_fraud_case(transaction, 1.0, 'BLOCK', 'Rule Engine')
        print(f"🛑 REGLA DURA: Transacción {transaction['transactionId'][:8]} BLOQUEADA por monto ({amount}).")
        return 
    # -------------------------------------------------

    # 1. Obtener y agregar datos del perfil
    profile = get_user_profile(user_id)
    if profile:
        total_tx = profile.get('total_tx_count', Decimal(0))
        total_amt = profile.get('total_amount', Decimal(0))
        
        # Enriquecer la transacción con datos agregados
        transaction['user_totalTxCount'] = int(total_tx)
        transaction['user_avgAmount'] = float(total_amt) / (int(total_tx) + 1) # Evitar división por cero
        
    else:
        # Asignar valores por defecto si no hay perfil
        transaction['user_totalTxCount'] = 0
        transaction['user_avgAmount'] = 0.0

    # 2. Enviar la transacción enriquecida al siguiente Stream (ML)
    send_to_next_kinesis_stream(transaction)
    
    # 3. Actualizar el perfil del usuario (después de la ingesta)
    update_user_profile(user_id, amount)
    
    print(f"Transacción {transaction['transactionId'][:8]} enriquecida. Avg Amt: {transaction.get('user_avgAmount', 0.0):.4f}")


# --- HANDLER PRINCIPAL DE LAMBDA ---
def lambda_handler(event, context):
    
    processed_count = 0
    
    for record in event['Records']:
        try:
            # Los datos de Kinesis vienen en base64
            payload = base64.b64decode(record['kinesis']['data']).decode('utf-8')
            transaction = json.loads(payload)
            
            handle_enrichment(transaction)
            
            processed_count += 1
            
        except Exception as e:
            print(f"❌ Error en el handler de Enrichment: {e}")
            
    print(f"\n✅ Lote procesado. {processed_count} transacciones enriquecidas.")
    return {'statusCode': 200, 'body': f'Procesados {processed_count} registros.'}