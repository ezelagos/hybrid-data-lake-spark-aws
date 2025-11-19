"""from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import time

def inicio():
    print("🏁 Inicio del proceso")

def procesar_usuarios():
    time.sleep(2)
    print("👤 Usuarios procesados")

def procesar_ventas():
    time.sleep(2)
    print("💰 Calculando ventas del día...")
    return 1500  # <--- ¡OJO! Al hacer return, Airflow guarda esto en XCom automáticamente

# Aquí viene la magia: 'ti' es "Task Instance" (el objeto que sabe buscar en el buzón)
def cierre(ti):
    # Buscamos el valor que dejó la tarea 'proc_ventas'
    total_ventas = ti.xcom_pull(task_ids='proc_ventas')
    
    print(f"💾 Guardando reporte en base de datos...")
    print(f"🤑 El total de ventas recibido fue: ${total_ventas}")

with DAG(
    dag_id='dag_con_xcoms', # Nombre nuevo
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False
) as dag:
    
    t_inicio = PythonOperator(task_id='inicio', python_callable=inicio)
    t_usuarios = PythonOperator(task_id='proc_usuarios', python_callable=procesar_usuarios)
    t_ventas = PythonOperator(task_id='proc_ventas', python_callable=procesar_ventas)
    
    t_cierre = PythonOperator(
        task_id='cierre', 
        python_callable=cierre
        # Nota: No necesitamos pasar 'ti' aquí explícitamente, Airflow lo inyecta mágicamente
    )

    t_inicio >> [t_usuarios, t_ventas] >> t_cierre"""


from airflow.decorators import dag, task
from datetime import datetime
import time

# 1. Definimos el DAG usando un decorador (@dag) en lugar de 'with dag'
@dag(
    dag_id = 'etl_moderno_pythonico',
    start_date = datetime(2024, 1, 1),
    schedule = "* * * * *",
    catchup = False,
    tags = ['tutorial', 'moderno']
)

def generar_etl():
    # 2 Las tareas son funciones decoradas con @task
    @task
    def inicio():
        print("Inicio del proceso moderno")
    
    @task
    def procesar_usuarios():
        time.sleep(2)
        print("Usuarops procesados")
    
    @task
    def procesar_ventas():
        time.sleep(2)
        print("Calculando ventas...")
        return 1500 #AIRFLOW detecta este return automaticamente
    
    # 3. Recibimos 'MONTO' como argumento normal de puthon
    @task
    def cierre(monto: int):
        print("Guardamos en base de datos...")
        print(f"Total recibido (MAGICAMENTE): ${monto}")
    
    # 4. Invocacion (Aqui se define el grafo)
    #Iniciamos las tareas llamandolas como funciones

    start = inicio()
    users = procesar_usuarios()
    sales = procesar_ventas()

    # Pasamos el resultado de 'sales' como argumento a 'cierre'
    #AIRFLOW entiende: "Ah, cierre depende de sales"
    end = cierre(sales)

    # 5. Definimos dependencias explicitas para lo que no es datos
    # (START debe ir antes que todo y users debe terminar antes de end)
    start >> [users, sales]
    users >> end

#Invocamos la funcion principal para que AIRFLOW registre el DAG
generar_etl()