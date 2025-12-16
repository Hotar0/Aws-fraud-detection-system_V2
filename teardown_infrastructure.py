import boto3
import json
import os
import time
from botocore.exceptions import ClientError # Necesario para Kinesis

def load_config():
    """Carga la configuración desde el archivo JSON."""
    if os.path.exists("infra_config.json"):
        with open("infra_config.json", "r") as f:
            return json.load(f)
    return None

def empty_and_delete_bucket(s3_client, bucket_name):
    print(f"🗑️  Vaciando y eliminando Bucket: {bucket_name}...")
    try:
        # 1. Borrar todos los objetos dentro
        response = s3_client.list_objects_v2(Bucket=bucket_name)
        if 'Contents' in response:
            objects = [{'Key': obj['Key']} for obj in response['Contents']]
            s3_client.delete_objects(Bucket=bucket_name, Delete={'Objects': objects})
            print(f"   - {len(objects)} archivos borrados.")
        
        # 2. Borrar el bucket
        s3_client.delete_bucket(Bucket=bucket_name)
        print("   ✅ Bucket eliminado.")
    except Exception as e:
        print(f"   ⚠️  No se pudo eliminar el bucket (o ya no existe): {e}")

def delete_sqs_queue(sqs_client, queue_url):
    print(f"🗑️  Eliminando Cola SQS: {queue_url}...")
    try:
        sqs_client.delete_queue(QueueUrl=queue_url)
        print("   ✅ Cola eliminada.")
    except Exception as e:
        print(f"   ⚠️  Error eliminando cola: {e}")

# --- NUEVA FUNCIÓN PARA ELIMINAR KINESIS STREAM ---
def delete_kinesis_stream(kinesis_client, stream_name):
    print(f"🗑️  Eliminando Kinesis Stream: {stream_name}...")
    try:
        kinesis_client.delete_stream(
            StreamName=stream_name,
            EnforceConsumerDeletion=True # Asegura que los consumidores sean borrados
        )
        print("   ✅ Stream Kinesis eliminado.")
    except ClientError as e:
        if "ResourceNotFoundException" in str(e):
            print("   INFO: El Stream ya no existe.")
        else:
            print(f"   ⚠️  Error eliminando Stream Kinesis: {e}")
    except Exception as e:
        print(f"   ⚠️  Error desconocido eliminando Stream Kinesis: {e}")
# --------------------------------------------------

def delete_dynamo_table(dynamodb_client, table_name):
    print(f"🗑️  Eliminando Tabla DynamoDB: {table_name}...")
    try:
        dynamodb_client.delete_table(TableName=table_name)
        print("   ✅ Tabla eliminada (o en proceso).")
    except Exception as e:
        if "ResourceNotFoundException" in str(e):
            print("   INFO: La tabla ya no existe.")
        else:
            print(f"   ⚠️  Error eliminando tabla: {e}")

def delete_sns_topic(sns_client, topic_arn):
    print(f"🗑️  Eliminando Tópico SNS: {topic_arn}...")
    try:
        sns_client.delete_topic(TopicArn=topic_arn)
        print("   ✅ Tópico eliminado.")
    except Exception as e:
        print(f"   ⚠️  Error eliminando tópico: {e}")


def main():
    print("🛑 INICIANDO LIMPIEZA DE RECURSOS AWS (TEARDOWN)...")
    
    config = load_config()
    
    if not config:
        print("❌ Error: No se encontró 'infra_config.json'. Usando configuración por defecto.")
        # Configuración por defecto si falla el archivo
        config = {
            "AWS_REGION": "us-east-1",
            "QUEUE_URL": None,
            "REVIEW_QUEUE_URL": None,
            "SNS_TOPIC_ARN": None,
            "KINESIS_STREAM_NAME": "FraudTransactionStream",      # Para intentar borrarlo
            "KINESIS_MODEL_INPUT_STREAM": "FraudModelInputStream", # Para intentar borrarlo
            "DYNAMODB_TABLE_USER": "UserProfileTable",
            "DYNAMODB_TABLE_CASES": "FraudCasesTable",
            "BUCKET_NAME": None
        }

    region = config.get("AWS_REGION", "us-east-1")
    
    # Clientes AWS
    s3 = boto3.client('s3', region_name=region)
    sqs = boto3.client('sqs', region_name=region)
    dynamodb = boto3.client('dynamodb', region_name=region)
    sns = boto3.client('sns', region_name=region)
    kinesis = boto3.client('kinesis', region_name=region) # <--- CLIENTE KINESIS

    # 1. Borrar Kinesis Streams (NUEVOS)
    stream_ingesta = config.get("KINESIS_STREAM_NAME")
    if stream_ingesta:
        delete_kinesis_stream(kinesis, stream_ingesta)
        
    stream_ml_input = config.get("KINESIS_MODEL_INPUT_STREAM")
    if stream_ml_input:
        delete_kinesis_stream(kinesis, stream_ml_input)
        
    # 2. Borrar SQS de Revisión y Ingesta
    review_q_url = config.get("REVIEW_QUEUE_URL")
    if review_q_url:
        delete_sqs_queue(sqs, review_q_url)
        
    q_url = config.get("QUEUE_URL")
    if q_url:
        delete_sqs_queue(sqs, q_url)
    
    # 3. Borrar SNS Topic
    sns_arn = config.get("SNS_TOPIC_ARN")
    if sns_arn:
        delete_sns_topic(sns, sns_arn)
    
    # 4. Borrar DynamoDB
    delete_dynamo_table(dynamodb, config.get("DYNAMODB_TABLE_USER", "UserProfileTable"))
    delete_dynamo_table(dynamodb, config.get("DYNAMODB_TABLE_CASES", "FraudCasesTable"))

    # 5. Borrar S3
    bucket_name = config.get("BUCKET_NAME")
    if bucket_name:
        empty_and_delete_bucket(s3, bucket_name)
    else:
        print("⚠️  Nombre del bucket no encontrado en config. Revisa manualmente tu consola S3.")

    # Borrar archivo de config local
    if os.path.exists("infra_config.json"):
        os.remove("infra_config.json")
        print("🗑️  Archivo 'infra_config.json' eliminado.")

    print("\n✅ LIMPIEZA COMPLETA. Ya no se generarán costos.")

if __name__ == "__main__":
    main()