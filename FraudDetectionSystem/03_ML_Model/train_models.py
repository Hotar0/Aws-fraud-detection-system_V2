import pandas as pd
import xgboost as xgb
from sklearn.model_selection import train_test_split
from sklearn.metrics import classification_report, roc_auc_score, accuracy_score
import joblib
import os
import sys

# --- CONFIGURACIÓN DE RUTAS DINÁMICAS ---
# 1. Detectamos dónde está guardado este script (train_models.py)
BASE_DIR = os.path.dirname(os.path.abspath(__file__))

# 2. Definimos la ruta del dataset basada en tu captura de pantalla
# Opción A: Si está dentro de la carpeta 'dataset' (como en la foto)
DATASET_PATH = os.path.join(BASE_DIR, 'dataset', 'creditcard.csv')

# Opción B: Si decidiste sacarlo y dejarlo suelto junto al script, descomenta esta línea:
# DATASET_PATH = os.path.join(BASE_DIR, 'creditcard.csv')

# 3. Definimos dónde se guardarán los modelos
CHAMPION_DIR = os.path.join(BASE_DIR, 'champion')
CHALLENGER_DIR = os.path.join(BASE_DIR, 'challenger')

# Creamos las carpetas si no existen
os.makedirs(CHAMPION_DIR, exist_ok=True)
os.makedirs(CHALLENGER_DIR, exist_ok=True)

# Rutas finales de los archivos .joblib
MODEL_CHAMPION_PATH = os.path.join(CHAMPION_DIR, 'model_v1.joblib')
MODEL_CHALLENGER_PATH = os.path.join(CHALLENGER_DIR, 'model_v2.joblib')

def train_kaggle_models():
    print("\n--- 1. Carga de Datos Históricos (Kaggle) ---")
    
    if not os.path.exists(DATASET_PATH):
        print(f"❌ ERROR: No encuentro el archivo en: {DATASET_PATH}")
        print("   Verifica si el archivo 'creditcard.csv' está dentro de la carpeta 'dataset'.")
        sys.exit(1)

    print(f"🔄 Cargando dataset desde: {DATASET_PATH}")
    try:
        df = pd.read_csv(DATASET_PATH)
    except Exception as e:
        print(f"❌ Error leyendo el CSV: {e}")
        sys.exit(1)
    
    # Selección de Features Reales (V1..V28 + Amount)
    # Ignoramos 'Time' porque no aporta valor predictivo generalizable aquí
    features = [f'V{i}' for i in range(1, 29)] + ['Amount']
    target = 'Class'
    
    # Verificar que las columnas existan
    if 'V1' not in df.columns:
        print("❌ El CSV no parece ser el de Kaggle (faltan columnas V1-V28).")
        sys.exit(1)

    X = df[features]
    y = df[target]

    print(f"   ✅ Dataset cargado correctamente.")
    print(f"   Transacciones: {len(df)}")
    print(f"   Fraudes reales: {y.sum()}")

    # Split (80% entrenamiento / 20% prueba)
    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=0.2, random_state=42, stratify=y
    )
    
    # Calcular ratio para balancear el modelo (importante en fraude)
    scale_pos_weight = float(y_train.value_counts()[0]) / y_train.value_counts()[1]

    # --- 2. Entrenamiento Modelo Champion (V1 - Robusto) ---
    print("\n🏆 Entrenando Champion (V1)...")
    champion_model = xgb.XGBClassifier(
        objective='binary:logistic',
        eval_metric='auc',
        n_estimators=150,
        max_depth=6,
        learning_rate=0.05,
        scale_pos_weight=scale_pos_weight,
        random_state=42,
        n_jobs=-1
    )
    champion_model.fit(X_train, y_train)
    
    # Evaluación Champion
    probs_champ = champion_model.predict_proba(X_test)[:, 1]
    auc_champ = roc_auc_score(y_test, probs_champ)
    print(f"   👉 Champion AUC Score: {auc_champ:.4f}")
    
    joblib.dump(champion_model, MODEL_CHAMPION_PATH)
    print(f"   💾 Guardado en: {MODEL_CHAMPION_PATH}")

    # --- 3. Entrenamiento Modelo Challenger (V2 - Rápido) ---
    print("\n🥊 Entrenando Challenger (V2)...")
    challenger_model = xgb.XGBClassifier(
        objective='binary:logistic',
        eval_metric='auc',
        n_estimators=50,
        max_depth=3,
        learning_rate=0.1,
        scale_pos_weight=scale_pos_weight,
        random_state=123,
        n_jobs=-1
    )
    challenger_model.fit(X_train, y_train)

    # Evaluación Challenger
    probs_chall = challenger_model.predict_proba(X_test)[:, 1]
    auc_chall = roc_auc_score(y_test, probs_chall)
    print(f"   👉 Challenger AUC Score: {auc_chall:.4f}")

    joblib.dump(challenger_model, MODEL_CHALLENGER_PATH)
    print(f"   💾 Guardado en: {MODEL_CHALLENGER_PATH}")
    
    print("\n🎉 ¡PROCESO COMPLETADO EXITOSAMENTE!")

if __name__ == "__main__":
    train_kaggle_models()