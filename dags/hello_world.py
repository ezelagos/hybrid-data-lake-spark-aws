from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime

# 1. Definimos las funciones (La Logica)
def extraer_datos():
    print("Iniciando extraccion... Datos obtenidos de la fuente")

def transformar_datos():
    print("Limpiando y transformando datos...")

# 2. Configuramos el DAG
with DAG(
    dag_id = 'dag_con_dependencias',
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False
) as dag:
    
    # 3. Creamos la tarea 1
    tarea_extraccion = PythonOperator(
        task_id = 'extraer',
        python_callable=extraer_datos
    )

    # 4. Creamos la tarea 2
    tarea_transformacion = PythonOperator(
        task_id = 'transformar',
        python_callable = transformar_datos
    )

    # 5. Definimos la Dependencia (La flecha magica)
    tarea_extraccion >> tarea_transformacion
