import time
import json
import base64
import os
import sys
import boto3

# Importar las funciones de los dos scripts Lambda
from lambda_enrichment_function import lambda_handler as enrichment_handler
from lambda_ml_function import lambda_handler as ml_handler

# --- CONFIGURACIÓN GLOBAL (Lectura del archivo infra_config.json) ---
CONFIG = {}
kinesis_client = None

try:
    current_dir = os.path.dirname(os.path.abspath(__file__))
    # Subimos DOS niveles: 02_Lambda_Processor -> FraudDetectionSystem -> ROOT
    root_dir = os.path.dirname(os.path.dirname(current_dir)) 
    
    # La ruta del config es: [ROOT]/infra_config.json
    config_path = os.path.join(root_dir, 'infra_config.json') 
    
    if os.path.exists(config_path):
        with open(config_path, "r") as f:
            CONFIG = json.load(f)
    else:
        # Esto captura el error si se ejecuta desde una ruta incorrecta
        print(f"❌ ERROR: No se encontró infra_config.json en la ruta esperada: {config_path}")
        print("Asegúrate de ejecutar setup_infrastructure.py.")
        sys.exit(1)
        
    KINESIS_STREAM_INGESTA = CONFIG.get("KINESIS_STREAM_NAME")
    AWS_REGION = CONFIG.get("AWS_REGION")

    # Clientes de AWS para la cadena
    kinesis_client = boto3.client('kinesis', region_name=AWS_REGION)

except Exception as e:
    print(f"❌ ERROR: Fallo al cargar configuración o clientes AWS: {e}")
    sys.exit(1)

# --- INICIALIZACIÓN DE SHARD Y CADENA DE PROCESAMIENTO ---
def get_shard_iterator(stream_name, shard_id='shardId-000000000000'):
    """Obtiene un iterador para comenzar a leer desde el Stream de Kinesis."""
    try:
        response = kinesis_client.get_shard_iterator(
            StreamName=stream_name,
            ShardId=shard_id,
            ShardIteratorType='LATEST'
        )
        return response['ShardIterator']
    except Exception as e:
        print(f"❌ ERROR al obtener Shard Iterator: {e}")
        return None

def process_kinesis_chain():
    """Simula el flujo Kinesis -> Enrichment -> Kinesis -> ML."""
    
    # 1. Obtener el iterador del Stream de INGESTA (Entrada de Enrichment)
    shard_iterator = get_shard_iterator(KINESIS_STREAM_INGESTA)
    
    if not shard_iterator:
        return
    
    print(f"🎧 Iniciando procesamiento activo del Stream: {KINESIS_STREAM_INGESTA}...")
    
    current_iterator = shard_iterator
    
    while True:
        try:
            # 2. Leer un lote de registros (Máx. 10MB)
            response = kinesis_client.get_records(
                ShardIterator=current_iterator,
                Limit=100  # Máximo de registros por lote
            )
            
            records = response['Records']
            
            if records:
                # 3. Formatear los registros al formato de Evento Lambda
                # ESTA CORRECCIÓN RESUELVE EL ERROR: 'kinesis'
                formatted_records = []
                for record in records:
                    formatted_records.append({
                        # Envolvemos los datos ligeros de Kinesis en la estructura que Lambda espera
                        'kinesis': {
                            'data': record['Data'],
                            'partitionKey': record['PartitionKey'], 
                            'sequenceNumber': record['SequenceNumber']
                        }
                    })

                simulated_event = {'Records': formatted_records}
                
                # 4. EJECUTAR CADENA: ENRICHMENT -> ML
                
                # Ejecutamos Enrichment (simulado)
                enrichment_handler(simulated_event, None) 
                
                # Ejecutamos ML (simulado)
                ml_handler(simulated_event, None)
                
                print(f"   ✅ Lote de {len(records)} transacciones procesado (Enrichment/ML)")

            
            # 5. Actualizar iterador para el siguiente lote
            current_iterator = response.get('NextShardIterator')
            if not current_iterator:
                print("   💤 No hay más registros, esperando nuevo tráfico...")
                time.sleep(5)
                # Si el iterador se agota, volvemos a obtener el iterador LATEST para nuevos datos.
                current_iterator = get_shard_iterator(KINESIS_STREAM_INGESTA)
                continue
                
            time.sleep(0.5) # Pausa breve para no agotar los límites de Boto3
            
        except Exception as e:
            print(f"❌ ERROR CRÍTICO en el bucle de Kinesis: {e}")
            time.sleep(5)

if __name__ == "__main__":
    process_kinesis_chain()