import boto3
import json
import time
import os
import sys
from botocore.exceptions import ClientError

# --- Configuration ---
AWS_REGION = "us-east-1"
PROJECT_NAME = "fraud-detection-system"
# Generar un nombre único para el bucket S3
BUCKET_NAME = f"{PROJECT_NAME}-datalake-{int(time.time())}" 
QUEUE_NAME = "FraudTransactionsQueue" # SQS Ingesta (Original)
DYNAMODB_TABLE_USER = "UserProfileTable"
DYNAMODB_TABLE_CASES = "FraudCasesTable"
# --- RECURSOS PARA LA ARQUITECTURA SERVERLESS ---
SNS_TOPIC_NAME = "FraudAlertsTopic"
REVIEW_QUEUE_NAME = "FraudReviewQueue"
KINESIS_STREAM_NAME = "FraudTransactionStream"      # Stream 1: Ingesta (Entrada Enrichment)
KINESIS_MODEL_INPUT_STREAM = "FraudModelInputStream" # Stream 2: Entrada ML (Salida Enrichment)
# ------------------------------------------------
IAM_ROLE_NAME = "FraudDetectionRole"
ATHENA_DB = "fraud_detection_db"
ATHENA_OUTPUT = f"s3://{BUCKET_NAME}/athena-query-results/"


def create_s3_bucket(s3_client):
    print(f"Creating S3 bucket: {BUCKET_NAME}...")
    try:
        if AWS_REGION == "us-east-1":
            s3_client.create_bucket(Bucket=BUCKET_NAME)
        else:
            s3_client.create_bucket(
                Bucket=BUCKET_NAME,
                CreateBucketConfiguration={'LocationConstraint': AWS_REGION}
            )
        print(f"S3 Bucket created: {BUCKET_NAME}")
        return True
    except Exception as e:
        if "BucketAlreadyOwnedByYou" in str(e):
             print(f"S3 Bucket {BUCKET_NAME} already exists.")
             return True
        print(f"Error creating S3 bucket: {e}")
        return False


# --- FUNCIÓN PARA CREAR KINESIS STREAMS (MODIFICADA) ---
def create_kinesis_stream(kinesis_client, stream_name):
    print(f"Creating Kinesis Data Stream: {stream_name}...")
    try:
        kinesis_client.create_stream(
            StreamName=stream_name,
            ShardCount=1
        )
        # Esperar a que el stream esté activo
        waiter = kinesis_client.get_waiter('stream_exists')
        waiter.wait(
            StreamName=stream_name,
            WaiterConfig={'Delay': 5, 'MaxAttempts': 20}
        )
        print(f"✅ Kinesis Stream created: {stream_name}")
        return True
    except Exception as e:
        if "ResourceInUseException" in str(e):
             print(f"Kinesis Stream {stream_name} already exists.")
             return True
        print(f"❌ Error creating Kinesis Stream {stream_name}: {e}")
        return False
# -------------------------------------------------------------

def create_sqs_queue(sqs_client):
    print(f"Creating SQS Queue: {QUEUE_NAME}...")
    try:
        response = sqs_client.create_queue(QueueName=QUEUE_NAME)
        queue_url = response['QueueUrl']
        print(f"SQS Queue created: {queue_url}")
        return queue_url
    except Exception as e:
        if "QueueAlreadyExists" in str(e):
            response = sqs_client.get_queue_url(QueueName=QUEUE_NAME)
            return response['QueueUrl']
        print(f"Error creating SQS queue: {e}")
        return None

def create_review_queue(sqs_client):
    print(f"Creating Review SQS Queue: {REVIEW_QUEUE_NAME}...")
    try:
        response = sqs_client.create_queue(QueueName=REVIEW_QUEUE_NAME)
        queue_url = response['QueueUrl']
        print(f"SQS Review Queue created: {queue_url}")
        return queue_url
    except Exception as e:
        if "QueueAlreadyExists" in str(e):
            response = sqs_client.get_queue_url(QueueName=REVIEW_QUEUE_NAME)
            return response['QueueUrl']
        print(f"Error creating Review SQS queue: {e}")
        return None

def create_sns_topic(sns_client):
    print(f"Creating SNS Topic: {SNS_TOPIC_NAME}...")
    try:
        response = sns_client.create_topic(Name=SNS_TOPIC_NAME)
        topic_arn = response['TopicArn']
        print(f"SNS Topic created: {topic_arn}")
        return topic_arn
    except Exception as e:
        print(f"Error creating SNS topic: {e}")
        return None

def create_dynamodb_tables(dynamodb_client):
    print("Creating DynamoDB tables...")
    
    # UserProfileTable (Para Enrichment)
    try:
        dynamodb_client.create_table(
            TableName=DYNAMODB_TABLE_USER,
            KeySchema=[{'AttributeName': 'userId', 'KeyType': 'HASH'}],
            AttributeDefinitions=[{'AttributeName': 'userId', 'AttributeType': 'S'}],
            BillingMode='PAY_PER_REQUEST'
        )
        print(f"Table created: {DYNAMODB_TABLE_USER}")
    except Exception as e:
        if "ResourceInUseException" in str(e):
            print(f"Table {DYNAMODB_TABLE_USER} already exists.")
        else:
            print(f"Error creating {DYNAMODB_TABLE_USER}: {e}")

    # FraudCasesTable (Para persistir resultados de ML)
    try:
        dynamodb_client.create_table(
            TableName=DYNAMODB_TABLE_CASES,
            KeySchema=[{'AttributeName': 'caseId', 'KeyType': 'HASH'}],
            AttributeDefinitions=[{'AttributeName': 'caseId', 'AttributeType': 'S'}],
            BillingMode='PAY_PER_REQUEST'
        )
        print(f"Table created: {DYNAMODB_TABLE_CASES}")
    except Exception as e:
        if "ResourceInUseException" in str(e):
            print(f"Table {DYNAMODB_TABLE_CASES} already exists.")
        else:
            print(f"Error creating {DYNAMODB_TABLE_CASES}: {e}")

def create_athena_resources(athena_client):
    print(f"Creating Athena Database: {ATHENA_DB}...")
    try:
        # 1. Create Database
        create_db_query = f"CREATE DATABASE IF NOT EXISTS {ATHENA_DB};"
        athena_client.start_query_execution(
            QueryString=create_db_query,
            ResultConfiguration={'OutputLocation': ATHENA_OUTPUT}
        )
        print(f"Athena Database creation initiated: {ATHENA_DB}")
        time.sleep(5) # Wait for DB creation

        # 2. Create Table (Para leer logs de Firehose/S3)
        print("Creating Athena Table...")
        create_table_query = f"""
        CREATE EXTERNAL TABLE IF NOT EXISTS {ATHENA_DB}.transactions (
            transactionId STRING,
            userId STRING,
            merchantId STRING,
            amount DOUBLE,
            latitude DOUBLE,
            longitude DOUBLE,
            timestamp STRING,
            ipAddress STRING,
            cardHash STRING,
            isFraud BOOLEAN
        )
        ROW FORMAT SERDE 'org.openx.data.jsonserde.JsonSerDe'
        LOCATION 's3://{BUCKET_NAME}/transactions/raw/';
        """
        athena_client.start_query_execution(
            QueryString=create_table_query,
            QueryExecutionContext={'Database': ATHENA_DB},
            ResultConfiguration={'OutputLocation': ATHENA_OUTPUT}
        )
        print("Athena Table creation initiated.")
        return True
    except Exception as e:
        print(f"Error creating Athena resources: {e}")
        return False


def main():
    print("Starting Infrastructure Setup (Kinesis Version)...")
    
    # Initialize clients
    s3 = boto3.client('s3', region_name=AWS_REGION)
    sqs = boto3.client('sqs', region_name=AWS_REGION)
    dynamodb = boto3.client('dynamodb', region_name=AWS_REGION)
    athena = boto3.client('athena', region_name=AWS_REGION)
    sns = boto3.client('sns', region_name=AWS_REGION)
    sts = boto3.client('sts')
    kinesis = boto3.client('kinesis', region_name=AWS_REGION) 
    
    try:
        account_id = sts.get_caller_identity()["Account"]
        print(f"Account ID: {account_id}")
    except ClientError as e:
        print(f"❌ Error de credenciales AWS: {e}. Asegúrate de que AWS CLI esté configurado.")
        sys.exit(1)
    
    # 1. Create S3 Bucket
    create_s3_bucket(s3)
    
    # 2. Create DynamoDB Tables (Necesarias para el Enrichment)
    create_dynamodb_tables(dynamodb)
    
    # 3. Create Kinesis Streams
    create_kinesis_stream(kinesis, KINESIS_STREAM_NAME)       # Stream 1: Ingesta (Entrada Enrichment)
    create_kinesis_stream(kinesis, KINESIS_MODEL_INPUT_STREAM) # Stream 2: Entrada ML (Salida Enrichment)
    
    # 4. Create SQS Queue (Ingesta - opcional, pero se crea)
    queue_url = create_sqs_queue(sqs)
    
    # 5. Create SNS Topic (Alertas y Decisiones)
    sns_topic_arn = create_sns_topic(sns)
    
    # 6. Create Review SQS Queue (Revisión Manual)
    review_queue_url = create_review_queue(sqs)
    
    # 7. Create Athena Resources (Para análisis posterior de S3)
    create_athena_resources(athena)
        
    print("\nSetup Complete!")
    print(f"S3 Bucket: {BUCKET_NAME}")
    print(f"Kinesis Ingesta: {KINESIS_STREAM_NAME}")
    print(f"Kinesis ML Input: {KINESIS_MODEL_INPUT_STREAM}")
    print(f"DynamoDB User Profile: {DYNAMODB_TABLE_USER}")
    
    # Save config to file for other scripts to use
    config = {
        "BUCKET_NAME": BUCKET_NAME,
        "QUEUE_NAME": QUEUE_NAME, 
        "QUEUE_URL": queue_url,
        "REVIEW_QUEUE_URL": review_queue_url,
        "SNS_TOPIC_ARN": sns_topic_arn,
        "AWS_REGION": AWS_REGION,
        "DYNAMODB_TABLE_USER": DYNAMODB_TABLE_USER,
        "DYNAMODB_TABLE_CASES": DYNAMODB_TABLE_CASES,
        "KINESIS_STREAM_NAME": KINESIS_STREAM_NAME,
        "KINESIS_MODEL_INPUT_STREAM": KINESIS_MODEL_INPUT_STREAM,
        "ATHENA_DB": ATHENA_DB,
        "ATHENA_OUTPUT": ATHENA_OUTPUT
    }
    with open("infra_config.json", "w") as f:
        json.dump(config, f, indent=4)
    print("Configuration saved to infra_config.json")

if __name__ == "__main__":
    main()