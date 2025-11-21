# 🏦 Big Data Lakehouse: Hybrid Migration (On-Prem to AWS)

Este proyecto implementa un pipeline de Ingeniería de Datos **End-to-End** que simula la migración de un Data Warehouse financiero masivo (1.5 GB) hacia la nube.

## 🏗️ Arquitectura

El flujo de datos sigue una estrategia ELT Híbrida:
1.  **Ingesta (On-Premise):** Simulación de un entorno local procesando archivos CSV crudos.
2.  **Procesamiento Distribuido (Spark):** Cluster de **Apache Spark 3.5** ejecutándose sobre Docker para transformar y particionar datos masivos.
3.  **Almacenamiento (Cloud):** Carga automatizada a **AWS S3** (Bronze Layer) mediante Airflow Hooks.
4.  **Analytics (Serverless):** Integración con **AWS Athena** para consultas SQL sobre archivos Parquet.

## 🛠️ Tech Stack

* **Orquestación:** Apache Airflow 2.10
* **Procesamiento:** PySpark 3.5 (Java 17)
* **Infraestructura:** Docker & Docker Compose
* **Cloud:** AWS S3, Athena, EC2

## 📊 Diagrama del Flujo de Datos

```mermaid
graph LR
    subgraph Local_Docker ["🖥️ Local Environment (Docker)"]
        direction TB
        CSV[(CSV Files<br>Landing Zone)]
        Spark[("🔥 Apache Spark<br>(Processing & Optimization)")]
        Airflow{{"✈️ Apache Airflow<br>(Orchestrator)"}}
    end

    subgraph AWS_Cloud ["☁️ AWS Cloud"]
        direction TB
        S3[("🪣 AWS S3<br>(Data Lake / Bronze)")]
        Athena("🔍 AWS Athena<br>(Serverless SQL)")
    end

    CSV -->|Raw Data| Spark
    Airflow -->|Trigger| Spark
    Spark -->|Parquet Files| S3
    Airflow -->|S3Hook Upload| S3
    S3 -->|Schema-on-Read| Athena
    
    style Local_Docker fill:#e1f5fe,stroke:#01579b,stroke-width:2px
    style AWS_Cloud fill:#fff3e0,stroke:#e65100,stroke-width:2px
    style Spark fill:#ffcc80,stroke:#ef6c00,color:black
    style Airflow fill:#b3e5fc,stroke:#0277bd,color:black
    style S3 fill:#ffab91,stroke:#d84315,color:black
    style Athena fill:#cfd8dc,stroke:#455a64,color:black
```
