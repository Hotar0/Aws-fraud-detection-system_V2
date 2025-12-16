import streamlit as st
import boto3
import pandas as pd
import time
import json
import os
from decimal import Decimal
import random 

# --- CONFIGURACIÓN DE RUTAS Y CONEXIÓN ---
try:
    current_dir = os.path.dirname(os.path.abspath(__file__))
    # Subimos dos niveles (desde 06_Dashboard_Streamlit/dashboard.py -> aws-fraud-detection-system-master)
    project_root = os.path.dirname(os.path.dirname(current_dir)) 
    config_path = os.path.join(project_root, 'infra_config.json')
    
    # Manejar el caso donde la ruta absoluta falla, intentando la ruta relativa
    if not os.path.exists(config_path):
         config_path = os.path.join(os.path.dirname(os.path.dirname(current_dir)), 'infra_config.json') # Intento doble
         if not os.path.exists(config_path):
            raise FileNotFoundError("infra_config.json not found in expected paths.")
    
    with open(config_path, "r") as f:
        config = json.load(f)
        REGION = config["AWS_REGION"]
        TABLE_CASES = config["DYNAMODB_TABLE_CASES"]
        
except FileNotFoundError as e:
    st.error(f"❌ Error: 'infra_config.json' no encontrado. Asegúrate de que el path sea correcto. Detalles: {e}")
    REGION = "us-east-1"
    TABLE_CASES = "FraudCasesTable" 


# Inicializar Cliente DynamoDB
try:
    dynamodb = boto3.resource('dynamodb', region_name=REGION)
    table = dynamodb.Table(TABLE_CASES)
except Exception as e:
    st.error(f"❌ Error al inicializar DynamoDB: {e}")
    st.stop()


# --- FUNCIÓN DE CONVERSIÓN ROBUSTA ---
def safe_to_float(value):
    """Convierte de forma segura Decimal, String o None a float (0.0 si falla)."""
    if value is None or value == '':
        return 0.0
    if isinstance(value, Decimal):
        return float(value)
    try:
        # Esto maneja las cadenas de texto 
        return float(str(value).strip())
    except (ValueError, TypeError):
        return 0.0

def get_fraud_cases():
    """Escanea la tabla DynamoDB y retorna los resultados como DataFrame,
       aplicando la conversión robusta a los campos numéricos."""
    try:
        response = table.scan()
        data = response['Items']
        
        # Continuar escaneando si hay más resultados (paginación)
        while 'LastEvaluatedKey' in response:
            response = table.scan(ExclusiveStartKey=response['LastEvaluatedKey'])
            data.extend(response['Items'])

        df = pd.DataFrame(data)
        
        if df.empty:
            # CORRECCIÓN: Usar 'riskScore' en las columnas por defecto
            return pd.DataFrame(columns=['caseId', 'userId', 'timestamp', 'amount', 'decision', 'riskScore']) 
        
        # --- APLICACIÓN DE LA CONVERSIÓN CRÍTICA ---
        
        # CORRECCIÓN CLAVE: Usar 'riskScore' en lugar de 'fraudScore'
        if 'riskScore' in df.columns:
            df['riskScore'] = df['riskScore'].apply(safe_to_float)
            df['riskScore'] = pd.to_numeric(df['riskScore'], errors='coerce') 
        
        if 'amount' in df.columns:
            df['amount'] = df['amount'].apply(safe_to_float)
            df['amount'] = pd.to_numeric(df['amount'], errors='coerce')

        df = df.fillna(0.0)
        # ---------------------------------------------
        
        return df
        
    except Exception as e:
        st.error(f"Error leyendo y procesando datos de DynamoDB: {e}")
        return pd.DataFrame()


# --- Streamlit UI ---
st.set_page_config(layout="wide", page_title="Amazon Fraud Detection System")
st.title("🛡️ Amazon Fraud Detection System")

# Placeholder para auto-refresh
placeholder = st.empty()

while True:
    df_cases = get_fraud_cases()

    with placeholder.container():
        
        # --- Mostrar Estado ---
        st.subheader("Estado")
        st.success(f"Status: Connected to {TABLE_CASES} in {REGION}")
        
        # --- CÁLCULO DE MÉTRICAS AGREGADAS ---
        if not df_cases.empty:
            total_cases = df_cases.shape[0]
            
            # CORRECCIÓN CLAVE: Usar 'riskScore'
            avg_risk = df_cases['riskScore'].mean() 
            # CORRECCIÓN CLAVE: Usar 'riskScore'
            high_risk_count = df_cases[df_cases['riskScore'] >= 0.8].shape[0]
        else:
            total_cases = 0
            avg_risk = 0.0
            high_risk_count = 0
            
        
        # --- Mostrar Métricas ---
        col1, col2, col3 = st.columns(3)
        
        with col1:
            st.metric(label="Fraud Cases Detected", value=total_cases)
        
        with col2:
            st.metric(label="Avg Risk Score", value=f"{avg_risk:.2f}") 
            
        with col3:
            st.metric(label="High Risk Cases (>=0.8)", value=high_risk_count)

        
        st.markdown("---")
        
        # --- Tabla de Alertas Recientes ---
        st.header("🚨 Recent Fraud Alerts")
        
        if not df_cases.empty:
            df_display = df_cases.sort_values(by='timestamp', ascending=False)
            
            # Formatear números para la visualización
            df_display['amount'] = df_display['amount'].apply(lambda x: f"${x:,.2f}")
            
            # CORRECCIÓN CLAVE: Usar 'riskScore' para formatear
            df_display['riskScore'] = df_display['riskScore'].apply(lambda x: f"{x:.6f}") 
            
            # Seleccionar las columnas a mostrar (ajustado a los nombres reales)
            df_display = df_display[['caseId', 'userId', 'timestamp', 'amount', 'transactionId', 'decision', 'riskScore']]
            st.dataframe(df_display, use_container_width=True)
        else:
            st.info("No hay casos de fraude detectados aún.")

    # Refresh cada 5 segundos para tiempo real
    time.sleep(5)