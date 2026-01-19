from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import pandas as pd
import requests
import os
import boto3

# --- CLASE PROFESIONAL (POO) ---
class ExchangeRateClient:
    def __init__(self, base_currency="USD"):
        self.url = f"https://api.exchangerate-api.com/v4/latest/{base_currency}"
        self.data = None

    def extraer_datos(self):
        """Consulta la API y guarda la respuesta en self.data"""
        print(f"Conectando a {self.url}...")
        response = requests.get(self.url)
        self.data = response.json()
    

    def procesar_a_parquet(self, output_path):
        if not self.data:
            raise Exception("No hay datos")
        
        tasas = self.data['rates']
        
        # USA LOS MISMOS NOMBRES QUE EN TU SQL DE ATHENA
        df = pd.DataFrame([{
            'base': self.data.get('base', 'USD'), # Agregamos 'base'
            'moneda_destino': 'PEN',              # Coincide con SQL
            'tipo_cambio': tasas['PEN'],          # Coincide con SQL
            'fecha_api': self.data.get('date'),    # Coincide con SQL
            'fecha_proceso': datetime.now()       # Coincide con SQL
        }])
        
        df.to_parquet(output_path, engine='pyarrow', index=False)


# --- FUNCIONES QUE LLAMARÁ AIRFLOW (Glue Code) ---

def task_ext_y_trf():
    client = ExchangeRateClient(base_currency="USD")
    client.extraer_datos()
    
    ruta_local = '/opt/airflow/dags/precio_dolar.parquet'
    client.procesar_a_parquet(ruta_local)

def task_upload_to_s3():
    bucket = os.getenv('BUCKET_NAME')
    local_file = '/opt/airflow/dags/precio_dolar.parquet'
    
    # --- LÓGICA DE PARTICIONAMIENTO ---
    ahora = datetime.now()
    year = ahora.strftime('%Y')
    month = ahora.strftime('%m')
    day = ahora.strftime('%d')
    
    # Creamos una ruta tipo: finanzas/year=2026/month=01/day=19/data.parquet
    s3_path = f"finanzas/year={year}/month={month}/day={day}/precio_dolar.parquet"

    s3 = boto3.client('s3', 
                      aws_access_key_id=os.getenv('AWS_ACCESS_KEY_ID'), 
                      aws_secret_access_key=os.getenv('AWS_SECRET_ACCESS_KEY'))
    
    print(f"Subiendo a S3 en la ruta: {s3_path}")
    s3.upload_file(local_file, bucket, s3_path)

def task_cleanup_local():
    ruta_local = '/opt/airflow/dags/precio_dolar.parquet'
    
    if os.path.exists(ruta_local):
        os.remove(ruta_local)
        print(f"Archivo {ruta_local} eliminado exitosamente del contenedor.")
    else:
        print("El archivo no existe, nada que limpiar.")
# --- ESQUELETO DEL DAG ---

with DAG(
    'dag_ingesta_finanzas_s3',
    default_args={'owner': 'brayan_de', 'retries': 1},
    description='Monitoreo de tipo de cambio USD/PEN',
    schedule_interval='@daily',
    start_date=datetime(2026, 1, 1),
    catchup=False
) as dag:

    t1 = PythonOperator(
        task_id='ext_trf_finanzas',
        python_callable=task_ext_y_trf
    )

    t2 = PythonOperator(
        task_id='ld_s3_finanzas',
        python_callable=task_upload_to_s3
    )
    
    t3 = PythonOperator(
        task_id='limpieza_local',
        python_callable=task_cleanup_local
    )

    t1 >> t2 >> t3