Proyecto Integrador: FleetLogix - Modernización Logística y Data Warehouse

📋 Descripción General del Proyecto

FleetLogix es un proyecto de modernización de infraestructura de datos diseñado para transformar un sistema logístico transaccional legacy (PostgreSQL) en un ecosistema de Data Warehouse Dimensional (Snowflake) y Microservicios Cloud (AWS).
El objetivo principal es implementar una arquitectura robusta, escalable y orientada al análisis de datos para la toma de decisiones en tiempo real y la optimización de las operaciones de entrega de última milla.
________________________________________
🏗️ Arquitectura del Sistema

El proyecto se divide en tres capas principales:
1.	Capa Transaccional (OLTP): PostgreSQL.
2.	Capa de Analítica (OLAP): Snowflake.
3.	Capa Operacional/Microservicios (Cloud): AWS (Lambda, DynamoDB, Kinesis, S3).
Diagrama de Arquitectura End-to-End
________________________________________
🛠️ Avance 1: Análisis del Modelo y Generación de Datos

Archivo	Descripción
fleetlogix_db_schema.sql	Definición de las 6 tablas relacionales originales (DDL).
01_data_generation.py	Script Python robusto para poblar las 6 tablas con +500,000 registros sintéticos (trips, deliveries, maintenance, etc.) garantizando la integridad referencial y consistencia temporal.
Documentación/Análisis_del_modelo_proporcionado.pdf	Documento que detalla las relaciones, constraints y el Diagrama Entidad-Relación (ER) del modelo PostgreSQL.
Exportar a Hojas de cálculo

🔑 Instrucciones de Ejecución

1.	Asegúrese de tener una instancia de PostgreSQL (v15+) ejecutándose localmente.
2.	Cree la base de datos vacía (ej. FleetLogixDB).
3.	Ejecute el DDL: psql -f fleetlogix_db_schema.sql
4.	Ejecute el script de generación de datos: python 01_data_generation.py
________________________________________
📊 Avance 2: Análisis de Queries y Optimización SQL

Archivo	Descripción
02_queries_analysis.sql	8 Queries de Negocio (Básicas, Intermedias, Avanzadas) que resuelven problemas operativos reales. Utiliza CTEs (Common Table Expressions), Funciones de Ventana y lógica de negocio avanzada.
03_optimization_indexes.sql	Estrategia de Optimización basada en EXPLAIN ANALYZE. Incluye 5 índices compuestos clave (idx_trips_composite_joins, idx_deliveries_scheduled_datetime, etc.) para mejorar el rendimiento de las consultas.
Documentación/Manual_Consultas_SQL.pdf	Documento que analiza el propósito, la lógica y el resultado de las 8 queries de negocio.
Exportar a Hojas de cálculo
________________________________________
💾 Avance 3: Data Warehouse y Pipeline ETL

Esta etapa migra los datos del sistema transaccional (PostgreSQL) al Data Warehouse (Snowflake) bajo un Modelo Dimensional (Esquema Estrella).
Archivo	Descripción
04_dimensional_model.sql	DDL de Snowflake para crear el Data Warehouse: 5 tablas de Dimensión (dim_date, dim_driver, dim_vehicle, dim_route, dim_customer) y 1 tabla de Hechos (fact_deliveries).
05_etl_pipeline.py	Pipeline ETL ejecutable (clase FleetLogixETL) que orquesta la carga de datos. Implementa lógica de: SCD Tipo 2 (para dim_driver), Chunking (para fact_deliveries) y cálculo de métricas (eficiencia de combustible, tiempo de entrega, etc.).
Documentación/Análisis_Snowflake_ETL.pdf	Documento que detalla la documentación técnica del pipeline, incluyendo SCD y transformaciones de métricas.
Exportar a Hojas de cálculo

🔑 Instrucciones de Ejecución del ETL

1.	Asegúrese de que las credenciales de PostgreSQL y Snowflake estén configuradas en 05_etl_pipeline.py.
2.	Ejecute el script (ejecuta una carga inicial e inicia la programación diaria): python 05_etl_pipeline.py
________________________________________
☁️ Avance 4: Arquitectura AWS y Microservicios

Se define una arquitectura cloud serverless para el procesamiento de eventos en tiempo real y la funcionalidad de la aplicación móvil.
Archivo	Descripción
06_aws_setup.py	Script de simulación de infraestructura AWS. Define la creación de recursos clave: RDS (PostgreSQL), S3 (Data Lake), y 4 tablas en DynamoDB (para datos operacionales en tiempo real).
lambda_functions.py	3 Funciones Lambda simuladas: lambda_verificar_entrega (API Driven), lambda_calcular_eta (Scheduled), y lambda_alertas_desvio (Kinesis Triggered) que utiliza SNS para notificaciones.
Documentación/aws_architecture_diagram.png	Diagrama de Arquitectura AWS que muestra el flujo de datos entre API Gateway, Kinesis, Lambda, DynamoDB y SNS.
Documentación/AWS_Análisis_Arquitectura.pdf	Documento que justifica la elección de servicios, detalla las tablas NoSQL y explica la lógica de negocio de las funciones Lambda.
Exportar a Hojas de cálculo
________________________________________
📝 Documentación

Todos los análisis y resultados del proyecto están consolidados en la carpeta Documentación/ en formato PDF, siguiendo los requisitos de cada avance.
Documento	Avance Correspondiente
README.pdf	Guía General del Proyecto
Análisis_del_modelo_proporcionado.pdf	 (Análisis ER)
Manual_Consultas_SQL.pdf	 (Análisis de Queries)
Análisis_Snowflake_ETL.pdf	 (Documentación del ETL)
AWS_Análisis_Arquitectura.pdf	 (Análisis Cloud)
aws_architecture_diagram.png	 (Artefacto visual)

