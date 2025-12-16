import boto3
import json
import time
import os
import sys
import base64
from botocore.exceptions import ClientError
from datetime import datetime

# --- IMPORTAR LÓGICA CENTRAL DEL DETECTOR ---
# IMPORTANTE: Reutilizamos las funciones de predicción y decisión
# del archivo fraud_detector_service.py para evitar duplicar código.
try:
    from fraud_detector_service import (
        model, REGION, TABLE_CASES, QUEUE_URL, SNS_TOPIC_ARN,
        TABLE_CASES, predict_fraud_ml, save_fraud_case, sqs, sns,
        process_message # Usaremos la lógica de decisión si es viable
    )
    
    # IMPORTAMOS SOLO LA LÓGICA INTERNA DE DECISIÓN DE FRAUDE
    def get_decision_logic():
        """Extrae y retorna la lógica de la función process_message."""
        # Esto es un truco para obtener la lógica que necesitamos sin reescribir todo
        return process_message.__code__
        
except ImportError as e:
    print(f"❌ Error al importar lógica del detector: {e}")
    print("Asegúrate de que 'fraud_detector_service.py' esté en la misma carpeta.")
    sys.exit(1)


# --- CONFIGURACIÓN DEL STREAM KINESIS ---
STREAM_NAME = "FraudTransactionStream" 
# Inicializar cliente KINESIS
kinesis_client = boto3.client('kinesis', region_name=REGION)
fraud_cases_table = boto3.resource('dynamodb', region_name=REGION).Table(TABLE_CASES)


def process_kinesis_record(kinesis_record):
    """
    Simula el trabajo del 'lambda_handler' para cada registro de Kinesis.
    Ejecuta la lógica de detección y las acciones (DynamoDB, SNS, SQS).
    """
    try:
        # 1. Decodificar los datos de Kinesis (están en Base64)
        data_bytes = kinesis_record['Data']
        data_json_str = base64.b64decode(data_bytes).decode('utf-8')
        transaction = json.loads(data_json_str)

        tx_id = transaction.get('transactionId')
        user_id = transaction.get('userId')
        amount = transaction.get('amount')
        
        # Feedback visual rápido
        print(f"⚡ Procesando {tx_id[:8]}... (${amount}) (Kinesis)", end="\r")

        # --- LÓGICA DE DETECCIÓN Y DECISIÓN (REUTILIZADA DE fraud_detector_service) ---
        
        # 1. Predicción ML (El motor)
        fraud_score = predict_fraud_ml(transaction)
        
        # 2. Lógica de Decisión
        THRESHOLD_BLOCK = 0.85 
        THRESHOLD_REVIEW = 0.60 
        
        action = "ALLOW"
        reason = "LEGITIMATE"
        
        if fraud_score >= THRESHOLD_BLOCK:
            action = "BLOCK"
            reason = "ML_BLOCK_HIGH_RISK"
        elif fraud_score >= THRESHOLD_REVIEW:
            action = "REVIEW"
            reason = "ML_REVIEW_MEDIUM_RISK"
        
        print(f"\n📢 Decisión: {action} | Score: {fraud_score:.4f} | TX: {tx_id[:8]} (Kinesis)")

        
        # 3. Acción (SNS, SQS, DynamoDB)
        if action == "ALLOW" or action == "BLOCK":
            # Usar SNS para decisiones inmediatas (Allow/Block)
            sns.publish(
                TopicArn=SNS_TOPIC_ARN,
                Message=json.dumps({'default': f"{action}:{tx_id}:{user_id}", 'transaction': transaction}),
                Subject=f"Fraud Decision: {action}"
            )
            
            # Persistir en DynamoDB solo si es BLOCK
            if action == "BLOCK":
                save_fraud_case(transaction, fraud_score, reason)
                print(f"   ✅ Caso Bloqueado y Guardado en DynamoDB.")

        elif action == "REVIEW":
            # Usar SQS de Revisión para el flujo humano
            sqs.send_message(
                QueueUrl=REVIEW_QUEUE_URL,
                MessageBody=data_json_str # Enviamos el JSON sin procesar a la cola de revisión
            )
            # Persistir el caso de revisión en DynamoDB
            save_fraud_case(transaction, fraud_score, reason)
            print(f"   ✅ Enviado a SQS Review Queue y Guardado en DynamoDB.")

    except Exception as e:
        print(f"\n❌ Error procesando registro Kinesis: {e}")


def get_shard_iterator(stream_name, shard_id):
    """Obtiene un iterador para comenzar a leer desde el último punto disponible."""
    response = kinesis_client.get_shard_iterator(
        StreamName=stream_name,
        ShardId=shard_id,
        ShardIteratorType='LATEST' # Comienza a leer los nuevos registros
    )
    return response['ShardIterator']

def main():
    print("="*50)
    print("🧠 SERVICIO DE DETECCIÓN: KINESIS CONSUMER (SIMULACIÓN LAMBDA)")
    print(f"📡 Leyendo Stream: {STREAM_NAME}")
    print("="*50)
    
    # 1. Obtener Shard ID
    try:
        response = kinesis_client.describe_stream(StreamName=STREAM_NAME)
        shard_id = response['StreamDescription']['Shards'][0]['ShardId']
        print(f"Shard ID encontrado: {shard_id}")
    except ClientError as e:
        print(f"❌ Error al conectar con Kinesis Stream '{STREAM_NAME}': {e}")
        print("Asegúrate de que el Stream esté activo en AWS (Paso 1).")
        sys.exit(1)

    # 2. Inicializar el iterador
    iterator = get_shard_iterator(STREAM_NAME, shard_id)
    
    # 3. Bucle de Lectura
    try:
        while True:
            # Solicitar registros
            response = kinesis_client.get_records(
                ShardIterator=iterator,
                Limit=100
            )
            
            records = response['Records']
            
            if records:
                # Procesar cada registro de Kinesis
                for kinesis_record in records:
                    process_kinesis_record(kinesis_record)
                
                print(f"🌊 Procesado lote de {len(records)} transacciones.")
            else:
                print("Esperando nuevos registros...", end="\r")

            # Actualizar el iterador para la próxima lectura
            iterator = response['NextShardIterator']
            
            # Esperar para evitar golpear límites de lectura (una lectura cada segundo)
            time.sleep(1.0)
            
    except ClientError as e:
        print(f"\n⚠️ Error de iterador de Kinesis: {e}. Puede que el iterador haya expirado.")
        time.sleep(5)
        # Podrías reiniciar el main(), pero para una demo, es mejor detener
    except KeyboardInterrupt:
        print("\n🛑 Consumidor de Kinesis detenido.")

if __name__ == "__main__":
    # La QUEUE_URL para SQS Ingesta ya no es necesaria, pero sí se necesita REVIEW_QUEUE_URL
    # y SNS_TOPIC_ARN que se importan de fraud_detector_service.py
    main()