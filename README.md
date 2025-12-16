# Sistema de Detección de Fraude en Tiempo Real con AWS (Edición Kinesis + Lambda)

![AWS](https://img.shields.io/badge/AWS-Kinesis%20%2B%20Lambda-red)
![Python](https://img.shields.io/badge/Python-3.8%2B-blue)
![Status](https://img.shields.io/badge/Status-Operational-green)

Pipeline de datos para detectar transacciones financieras fraudulentas **en tiempo real**, delegando mensajería, cómputo y almacenamiento a servicios clave de AWS.

---

## Arquitectura

Arquitectura desacoplada basada en *streams* para baja latencia:

1. **Ingesta**: **Kinesis Data Streams** (`FraudTransactionStream`) recibe el alto volumen de transacciones.
2. **Enriquecimiento**: **Lambda Enrichment** consulta **DynamoDB** (`UserProfileTable`) y agrega *features* de riesgo.
3. **Decisión ML**: **Lambda Real-time ML** evalúa con modelos (p. ej. XGBoost) y decide **BLOCK / REVIEW / ALLOW** (incluye A/B Testing).
4. **Acción & persistencia**:
   - **SNS** para alertas inmediatas,
   - **SQS** para cola de revisión manual,
   - **DynamoDB** (`FraudCasesTable`) para almacenar casos/resultados.
5. **Visualización**: **Streamlit Dashboard** muestra métricas y casos en tiempo real.

```mermaid
flowchart LR
  G[01_Data_Generator\ntransaction_generator.py] -->|PutRecords| K[Kinesis\nFraudTransactionStream]
  K --> E[Lambda Enrichment]
  E -->|GetItem| UP[DynamoDB\nUserProfileTable]
  E --> M[Lambda Real-time ML]
  M -->|Publish| SNS[SNS\nAlerts Topic]
  M -->|SendMessage| SQS[SQS\nReview Queue]
  M -->|PutItem| FC[DynamoDB\nFraudCasesTable]
  FC --> D[06_Dashboard_Streamlit\ndashboard.py]
```

---

## Características clave

- **Tiempo real**: procesamiento orientado a baja latencia con eventos.
- **ML en producción**: soporte para *Champion/Challenger* (A/B Testing).
- **Infraestructura como código**: scripts en Python (`boto3`) para crear y destruir recursos.
- **Observabilidad**: dashboard en Streamlit para métricas y alertas.

---

## 🛠️ Requisitos previos

- **AWS CLI** instalado y configurado (`aws configure`).
- **Python 3.8+** (recomendado usar `venv`).
- **Permisos** para crear **Kinesis, Lambda, DynamoDB, SQS y SNS**.
- (Opcional) Un **AWS Region** definido, por ejemplo vía `AWS_DEFAULT_REGION`.

---

## 🏁 Guía de ejecución

### 1) Preparar entorno Python

```powershell
# Crear y activar entorno virtual
python -m venv .venv
.\.venv\Scripts\Activate.ps1

# Actualizar pip (importante)
python -m pip install --upgrade pip

# Instalar dependencias
pip install -r requirements.txt
```

### 2) Aprovisionar infraestructura AWS

Crea **Kinesis Streams**, colas **SQS**, tópico **SNS** y tablas **DynamoDB**.

```powershell
python setup_infrastructure.py
```

Debe aparecer: `Setup Complete!`

### 3) Cargar perfiles de usuario (Feature Store)

Puebla `UserProfileTable` con datos simulados (necesarios para el enriquecimiento).

```powershell
python FraudDetectionSystem/00_Setup_Scripts/load_user_profiles.py
```

Debe aparecer algo como: `✅ Carga completada. Total: ... perfiles`

### 4) Entrenar (o generar) el modelo

Genera artefactos como `model_v1.joblib` y `model_v2.joblib` (Champion y Challenger) que el pipeline usa.

```powershell
python FraudDetectionSystem/03_ML_Model/train_models.py
```

Debe aparecer: `Models trained successfully`

### 5) Ejecutar el sistema (método de 3 terminales)

Abre **3 terminales de PowerShell** y activa el entorno en todas:

```powershell
.\.venv\Scripts\Activate.ps1
```

#### Terminal 1: Simulador de Lambdas 🧠 (Enrichment + ML)

```powershell
python FraudDetectionSystem/02_Lambda_Processor/lambda_processor_chain.py
```

Estado esperado: logs de consumo desde Kinesis y decisiones `ALLOW/REVIEW/BLOCK`.

> Nota: este archivo “encadena” las 2 Lambdas para la simulación local. Si no lo tienes, mira la sección **Notas**.

#### Terminal 2: Dashboard 📊

```powershell
python -m streamlit run FraudDetectionSystem/06_Dashboard_Streamlit/dashboard.py
```

Se abrirá en: `http://localhost:8501`

#### Terminal 3: Generador de tráfico 💳

Inyecta transacciones simuladas en Kinesis.

```powershell
python FraudDetectionSystem/01_Data_Generator/transaction_generator.py
```

Estado esperado: verás registros de envío a Kinesis.

---

## ⚠️ Limpieza (teardown)

**IMPORTANTE:** ejecuta esto al finalizar para borrar todos los recursos (**Kinesis, SQS, SNS, DynamoDB**) y evitar costos.

```powershell
python teardown_infrastructure.py
```

---

## 📂 Estructura del proyecto

- `FraudDetectionSystem/00_Setup_Scripts/`
  - `setup_infrastructure.py` — aprovisiona recursos en AWS
  - `load_user_profiles.py` — carga perfiles simulados a DynamoDB
  - `teardown_infrastructure.py` — destruye recursos (ahorro de costes)
- `FraudDetectionSystem/01_Data_Generator/transaction_generator.py` — genera transacciones y las envía a Kinesis
- `FraudDetectionSystem/02_Lambda_Processor/lambda_processor_chain.py` — simulación local del flujo Enrichment → ML
- `FraudDetectionSystem/03_ML_Model/train_models.py` — entrenamiento/generación de modelos
- `FraudDetectionSystem/06_Dashboard_Streamlit/dashboard.py` — dashboard en Streamlit

---

## Notas

### ¿Qué es `lambda_processor_chain.py`?

En AWS real, **Kinesis** dispara las Lambdas. En local, este script actúa como “orquestador”:
- lee de `FraudTransactionStream`,
- enriquece con `UserProfileTable`,
- evalúa el modelo,
- publica a SNS / envía a SQS / guarda en `FraudCasesTable`.