# 💰 Ingesta de Datos Financieros a S3

![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-017cee?style=flat&logo=apacheairflow&logoColor=white)
![Python](https://img.shields.io/badge/Python-3.11-blue?style=flat&logo=python&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-2496ED?style=flat&logo=docker&logoColor=white)
![AWS S3](https://img.shields.io/badge/AWS%20S3-232F3E?style=flat&logo=amazonaws&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-336791?style=flat&logo=postgresql&logoColor=white)

## 📋 Descripción

Sistema automatizado de ingesta de datos de tipos de cambio USD/PEN desde una API externa hacia Amazon S3, utilizando Apache Airflow orquestado en Docker. El DAG procesa datos financieros en tiempo real, los convierte a formato Parquet y los almacena con particionamiento temporal en S3.

## 🎯 Características Principales

✅ **Extracción diaria** de tipos de cambio desde API de exchangerate-api.com  
✅ **Transformación de datos** a formato Parquet con estructura columnar  
✅ **Carga automática** a S3 con particionamiento por fecha (year/month/day)  
✅ **Limpieza local** de archivos temporales después de la carga  
✅ **Orquestación** con Apache Airflow (2.7.1)  
✅ **Arquitectura containerizada** con Docker Compose  
✅ **Programación diaria** automática (ejecución cada medianoche)  
✅ **Diseño orientado a objetos** para mayor mantenibilidad  

## 🏗️ Arquitectura

```
┌─────────────────────────────────────────────────────────────┐
│                   Apache Airflow DAG                         │
│        dag_ingesta_finanzas_s3 (Ejecución: @daily)          │
└─────────────────────────────────────────────────────────────┘
            │
            ├─ Task 1: Extracción y Transformación
            │           └─ API → Parquet (local)
            │
            ├─ Task 2: Carga a S3
            │           └─ Local → S3 (particionado)
            │
            └─ Task 3: Limpieza Local
                        └─ Elimina archivos temporales

┌─────────────────────────────────────────────────────────────┐
│              Servicios Docker (docker-compose)              │
├─────────────────────────────────────────────────────────────┤
│ • PostgreSQL (base de datos metadata de Airflow)            │
│ • Airflow Webserver (UI en puerto 8080)                     │
│ • Airflow Scheduler (orquestación de DAGs)                  │
└─────────────────────────────────────────────────────────────┘
```

## 📂 Estructura del Proyecto

```
airflow_project/
├── docker-compose.yaml          # Configuración de servicios
├── .env                          # Variables de entorno (AWS credentials)
├── config/                       # Configuración adicional
├── dags/
│   ├── dag_ingesta_finanzas_s3.py   # DAG principal
│   └── __pycache__/
├── logs/                         # Logs de ejecución
│   └── dag_id=dag_ingesta_finanzas_s3/
│       └── run_id=.../
├── plugins/
│   └── exchange_tools.py         # Herramientas personalizadas
└── README.md
```

## 🚀 Instalación y Configuración

### Requisitos Previos

- Docker y Docker Compose instalados
- Credenciales de AWS (AWS_ACCESS_KEY_ID y AWS_SECRET_ACCESS_KEY)
- Bucket de S3 creado

### Paso 1: Clonar el Repositorio

```bash
git clone https://github.com/usuario/airflow-finanzas-s3.git
cd airflow_project
```

### Paso 2: Configurar Variables de Entorno

Crear archivo `.env` en la raíz del proyecto:

```env
# AWS Configuration
AWS_ACCESS_KEY_ID=tu_access_key_aqui
AWS_SECRET_ACCESS_KEY=tu_secret_key_aqui
BUCKET_NAME=tu_bucket_s3

# Airflow Configuration
AIRFLOW__CORE__DAGS_FOLDER=/opt/airflow/dags
AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=postgresql+psycopg2://airflow:airflow@postgres/airflow
```

### Paso 3: Iniciar los Servicios

```bash
docker-compose up -d
```

Esto iniciará:
- PostgreSQL (puerto predeterminado)
- Airflow Webserver (http://localhost:8080)
- Airflow Scheduler

### Paso 4: Acceder a Airflow

1. Abrir navegador: `http://localhost:8080`
2. Usuario por defecto: `airflow`
3. Contraseña por defecto: `airflow`

## 📊 Pipeline de Datos

### Task 1: Extracción y Transformación (`ext_trf_finanzas`)

```python
ExchangeRateClient(base_currency="USD")
    ├─ Consulta API: https://api.exchangerate-api.com/v4/latest/USD
    ├─ Extrae tipo de cambio USD/PEN
    └─ Convierte a Parquet con esquema:
       ├─ base (moneda base)
       ├─ moneda_destino (PEN)
       ├─ tipo_cambio (valor)
       ├─ fecha_api (del API)
       └─ fecha_proceso (ejecución)
```

**Ubicación local:** `/opt/airflow/dags/precio_dolar.parquet`

### Task 2: Carga a S3 (`ld_s3_finanzas`)

Estructura de particionamiento en S3:

```
s3://tu_bucket/finanzas/year=YYYY/month=MM/day=DD/precio_dolar.parquet
```

**Ejemplo:** `s3://tu_bucket/finanzas/year=2026/month=01/day=19/precio_dolar.parquet`

### Task 3: Limpieza Local (`limpieza_local`)

Elimina archivos temporales del contenedor para evitar consumo de espacio.

## 🔧 Configuración Detallada

### Variables de Entorno en docker-compose.yaml

```yaml
_PIP_ADDITIONAL_DEPENDENCIES=pandas requests pyarrow fastparquet boto3
```

**Dependencias instaladas:**
- `pandas`: Manipulación de DataFrames
- `requests`: Consultas HTTP a API
- `pyarrow`: Serialización a Parquet
- `fastparquet`: Alternativa para Parquet
- `boto3`: Cliente AWS para S3

### DAG Configuration

```python
DAG(
    'dag_ingesta_finanzas_s3',
    description='Monitoreo de tipo de cambio USD/PEN',
    schedule_interval='@daily',      # Ejecuta diariamente a las 00:00 UTC
    start_date=datetime(2026, 1, 1),
    catchup=False                    # No ejecuta runs faltantes
)
```

## 📈 Monitoreo y Logs

### Acceder a Logs en la UI

1. Ir a `http://localhost:8080`
2. Seleccionar el DAG: `dag_ingesta_finanzas_s3`
3. Ver runs y seleccionar una para ver detalles
4. En cada task, ver el log completo

### Logs en el Filesystem

```
logs/dag_id=dag_ingesta_finanzas_s3/
    run_id=manual__YYYY-MM-DDTHHMM.../
        task_id=ext_trf_finanzas/
        task_id=ld_s3_finanzas/
        task_id=limpieza_local/
```

## 🛠️ Desarrollo y Personalización

### Agregar Nuevas Monedas

Modifica el DAG para extraer múltiples monedas:

```python
def task_ext_y_trf():
    monedas = ['PEN', 'COP', 'MXN', 'BRL']
    client = ExchangeRateClient(base_currency="USD")
    client.extraer_datos()
    
    for moneda in monedas:
        ruta_local = f'/opt/airflow/dags/precio_{moneda.lower()}.parquet'
        # Procesar para cada moneda
```

### Cambiar Frecuencia de Ejecución

En `dag_ingesta_finanzas_s3.py`:

```python
# Para cada hora:
schedule_interval='@hourly'

# Para cada 6 horas:
schedule_interval='0 */6 * * *'

# Para un horario específico (15:30 UTC):
schedule_interval='30 15 * * *'
```

## 🐛 Solución de Problemas

### El DAG no aparece en Airflow

```bash
# Reiniciar el scheduler
docker-compose restart airflow-scheduler

# Verificar logs del scheduler
docker-compose logs -f airflow-scheduler
```

### Error de conexión a S3

```bash
# Verificar credenciales en .env
# Verificar que el bucket existe y es accesible
# Comprobar permisos IAM de AWS
```

### Base de datos PostgreSQL no inicia

```bash
# Limpiar volúmenes
docker-compose down -v
docker-compose up -d
```

## 📝 Formato de Datos en S3

### Esquema Parquet

| Columna | Tipo | Ejemplo |
|---------|------|---------|
| `base` | string | "USD" |
| `moneda_destino` | string | "PEN" |
| `tipo_cambio` | float | 3.87 |
| `fecha_api` | string | "2026-01-19" |
| `fecha_proceso` | timestamp | 2026-01-19 23:13:07 |

### Lectura desde S3 (con AWS Athena o Python)

```python
import boto3
import pandas as pd

s3 = boto3.client('s3')
obj = s3.get_object(
    Bucket='tu_bucket',
    Key='finanzas/year=2026/month=01/day=19/precio_dolar.parquet'
)
df = pd.read_parquet(obj['Body'])
print(df)
```

## 🔐 Seguridad

⚠️ **IMPORTANTE**: 
- Nunca commitear el archivo `.env` a Git
- Usar secretos de GitHub Actions o variables de entorno del sistema
- Rotar credenciales de AWS regularmente
- Usar roles IAM con permisos mínimos

Agregar a `.gitignore`:
```
.env
logs/
__pycache__/
*.pyc
```

## 📚 Referencias

- [Apache Airflow Documentation](https://airflow.apache.org/docs/)
- [exchangerate-api.com](https://www.exchangerate-api.com/)
- [AWS S3 Documentation](https://docs.aws.amazon.com/s3/)
- [Parquet Format](https://parquet.apache.org/)

## 📧 Contacto

**Autor:** Brayan
**Email:** brayanmembrillo@gmail.com.com  
**LinkedIn:** https://www.linkedin.com/in/bkms/

## 📄 Licencia

Este proyecto está bajo licencia MIT. Ver archivo `LICENSE` para más detalles.

---

**Última actualización:** Enero 2026  
**Versión:** 1.0.0
