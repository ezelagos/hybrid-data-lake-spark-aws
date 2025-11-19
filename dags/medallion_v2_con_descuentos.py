from airflow.decorators import dag, task
from datetime import datetime, timedelta
import pandas as pd
import os
import random

# Ruta correcta dentro del contenedor
BASE_PATH = "/opt/airflow/dags/data_lake"

@dag(
    dag_id='proyecto_medallion_v2',
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    default_args={'retries': 1, 'retry_delay': timedelta(minutes=5)},
    tags=['capstone', 'medallion']
)
def data_lake_pipeline():

    # --- GENERAR DATOS FALSOS ---
    @task
    def generar_archivos_landing(**kwargs):
        fecha = kwargs['ds'] 
        print(f"Generando datos simulados para el dia: {fecha}")

        # CORRECCIÓN: Todo alineado a 5000 filas exactas
        cantidad_filas = 5000

        data = {
            'transaccion_id': range(1, cantidad_filas + 1), # 1 a 5000
            'date': [fecha] * cantidad_filas,
            'product': [random.choice(['Guitarra Electrica', 'Guitarra Acustica', 'Guitarra Clasica', 'Bateria', 'Bajo', 'Marshall JCM 900', None]) for _ in range(cantidad_filas)],
            'amount': [random.uniform(30.0, 870.0) for _ in range(cantidad_filas)],
            'discount': [random.uniform(0.0, 0.50) for _ in range(cantidad_filas)],
            'status': [random.choice(['completed', 'failed', 'pending']) for _ in range(cantidad_filas)]
        }

        df = pd.DataFrame(data)
        
        output_path = f"{BASE_PATH}/landing/sales2_{fecha}.csv"
        df.to_csv(output_path, index=False)
        print(f"Archivo generado: {output_path}")
        return output_path
    
    # --- TAREA 1: BRONZE ---
    @task
    def ingerir_bronze(input_path: str):
        print(f"Ingestando bronze desde: {input_path}")
        df = pd.read_csv(input_path)
        df['_ingested_at'] = datetime.now()

        filename = os.path.basename(input_path).replace('.csv', '.parquet')
        output_path = f"{BASE_PATH}/bronze/{filename}"

        df.to_parquet(output_path, index=False)
        print(f"Guardado en BRONZE: {output_path}")
        return output_path
    
    # --- TAREA 2: SILVER ---
    @task
    def procesar_silver(input_path: str):
        print(f"Procesando limpieza desde: {input_path}")
        df = pd.read_parquet(input_path)
        
        initial_count = len(df)

        # 1. Filtrar solo transacciones completas
        df = df[df['status'] == 'completed']

        # 2. Eliminar filas donde el producto sea nulo (CORREGIDO: Usar corchetes [])
        df = df.dropna(subset=['product'])

        # 3. Asegurar que el monto sea positivo
        df = df[df['amount'] > 0]

        final_count = len(df)
        print(f"Filas eliminadas: {initial_count - final_count}")

        output_path = input_path.replace('bronze', 'silver')
        df.to_parquet(output_path, index=False)
        print(f"Guardado en SILVER: {output_path}")
        return output_path
    
    # --- TAREA 3: GOLD ---
    @task
    def calcular_kpi_gold(input_path: str):
        print(f"Calculando KPIs desde: {input_path}")
        df = pd.read_parquet(input_path)

        kpi_df = df.groupby('product')['amount'].sum().reset_index()
        kpi_df.columns = ['product', 'Total_Sales']
        kpi_df['Total_Sales'] = kpi_df['Total_Sales'].round(2)

        output_path = input_path.replace('silver', 'gold')
        kpi_df.to_parquet(output_path, index=False)

        print("REPORTE DE VENTAS DEL DIA (GOLD)")
        print(kpi_df)

        return output_path
    
    # --- ORQUESTACION ---
    ruta_landing = generar_archivos_landing()
    ruta_bronze = ingerir_bronze(ruta_landing)
    ruta_silver = procesar_silver(ruta_bronze)
    calcular_kpi_gold(ruta_silver)

# INSTANCIAR EL DAG
data_lake_pipeline()