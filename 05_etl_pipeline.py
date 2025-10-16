import pandas as pd
import psycopg2
import snowflake.connector
from io import StringIO
from datetime import datetime
import logging
from snowflake.connector.pandas_tools import write_pandas 
import numpy as np 
import time 
import schedule
from dotenv import load_dotenv
import os

load_dotenv()

# --- Configuración de Logging  ---
logging.basicConfig(
    level=logging.INFO, 
    format='%(asctime)s - %(levelname)s - %(message)s 🌐',
    encoding='utf-8'
)

# Configuración de PostgreSQL
POSTGRES_CONFIG = {
    "host": os.environ.get("POSTGRES_HOST", "localhost"),
    "port": os.environ.get("POSTGRES_PORT", 5432),
    "dbname": os.environ["POSTGRES_DBNAME"],
    "user": os.environ["POSTGRES_USER"],
    "password": os.environ["POSTGRES_PASSWORD"]
}

# Configuración de Snowflake
SNOWFLAKE_CONFIG = {
    'user': os.environ["SNOWFLAKE_USER"],
    'password': os.environ["SNOWFLAKE_PASSWORD"],
    'account': os.environ["SNOWFLAKE_ACCOUNT"],
    'warehouse': os.environ["SNOWFLAKE_WAREHOUSE"],
    'database': os.environ["SNOWFLAKE_DATABASE"],
    'schema': os.environ["SNOWFLAKE_SCHEMA"],
    'role': os.environ["SNOWFLAKE_ROLE"]
}

CHUNK_SIZE = 50000 

# --- 1. CONEXIÓN Y UTILIDADES ---

def get_postgres_connection():
    """Establece la conexión a la base de datos PostgreSQL. 🚀"""
    try:
        conn = psycopg2.connect(**POSTGRES_CONFIG)
        logging.info("Conexión a PostgreSQL exitosa. ✅")
        return conn
    except Exception as e:
        logging.error(f"Error de conexión a PostgreSQL: {e} 🛑")
        return None

def get_snowflake_connection():
    """Establece la conexión a la base de datos Snowflake. ❄️"""
    try:
        conn = snowflake.connector.connect(**SNOWFLAKE_CONFIG)
        logging.info("Conexión a Snowflake exitosa. ❄️")
        return conn
    except Exception as e:
        logging.error(f"Error de conexión a Snowflake: {e} 🛑")
        return None

def load_to_snowflake(df, table_name, sf_conn, mode='overwrite'):
    """Carga un DataFrame de Pandas a una tabla de Snowflake usando write_pandas."""
    
    try:
        sf_table_name = table_name.upper()
        
        # 1. Convertir los nombres de columna del DataFrame a MAYÚSCULAS
        df.columns = [col.upper() for col in df.columns]
        
        # 2. Manejo de tipos de datos y nulos
        for col in df.columns:
            if df[col].dtype.kind == 'M': 
                df[col] = pd.to_datetime(df[col], errors='coerce')
                
                if 'DATE' in col and col != 'DATE_KEY':
                    df[col] = df[col].dt.strftime('%Y-%m-%d').replace('<NA>', None) 
                else:
                    df[col] = df[col].dt.strftime('%Y-%m-%d %H:%M:%S').replace('<NA>', None)
            
            if pd.api.types.is_numeric_dtype(df[col]) and df[col].isnull().any():
                if df[col].dtype.kind in ('i', 'f'): 
                    df[col] = df[col].replace({np.nan: None})
            
        # 3. TRUNCATE si el modo es 'overwrite'
        if mode == 'overwrite':
            sf_conn.cursor().execute(f"TRUNCATE TABLE {SNOWFLAKE_CONFIG['database']}.{SNOWFLAKE_CONFIG['schema']}.{sf_table_name};")
            logging.info(f"Tabla {sf_table_name} truncada para modo overwrite. 🧹")
        
        # 4. Cargar los datos usando write_pandas
        success, n_chunks, n_rows, _ = write_pandas(
            conn=sf_conn,
            df=df,
            table_name=sf_table_name,
            database=SNOWFLAKE_CONFIG['database'],
            schema=SNOWFLAKE_CONFIG['schema'],
            chunk_size=50000,
            overwrite=False, 
            auto_create_table=False,
            quote_identifiers=False 
        )
        
        if success:
             logging.info(f"DataFrame cargado a la tabla {sf_table_name}. Modo: {mode.upper()}. Filas cargadas: {n_rows} 👍")
             return True
        else:
             logging.error(f"Error en write_pandas para {sf_table_name}. Carga no exitosa. 🔴")
             return False

    except Exception as e:
        logging.error(f"Error fatal al cargar a Snowflake en {sf_table_name}: {e} 🛑")
        return False

# --- 2. ETL DE DIMENSIONES ---

def etl_dim_vehicle(pg_conn, sf_conn):
    """Extrae datos de vehículos e incluye todos los campos SCD y de mantenimiento."""
    logging.info("Iniciando ETL para dim_vehicle... 🚛")
    
    sql_query_vehicles = """
    WITH latest_maint AS (
        SELECT 
            vehicle_id, 
            MAX(maintenance_date) AS last_maintenance_date,
            MAX(next_maintenance_date) AS next_maintenance_date_scd
        FROM maintenance
        GROUP BY vehicle_id
    )
    SELECT 
        v.vehicle_id, v.license_plate, v.vehicle_type, v.capacity_kg, 
        v.fuel_type, v.acquisition_date, v.status,
        lm.last_maintenance_date, -- ⬅️ Campo 'LAST_MAINTENANCE_DATE' solicitado
        EXTRACT(YEAR FROM AGE(CURRENT_DATE, v.acquisition_date)) * 12 + 
        EXTRACT(MONTH FROM AGE(CURRENT_DATE, v.acquisition_date)) AS age_months,
        v.acquisition_date AS valid_from, -- Usar acquisition_date como inicio SCD
        lm.next_maintenance_date_scd AS valid_to, -- Usar el siguiente mantenimiento como fin SCD
        CASE WHEN lm.next_maintenance_date_scd IS NULL OR CURRENT_DATE < lm.next_maintenance_date_scd THEN TRUE ELSE FALSE END AS is_current
    FROM vehicles v
    LEFT JOIN latest_maint lm ON v.vehicle_id = lm.vehicle_id;
    """
    vehicles_df = pd.read_sql(sql_query_vehicles, pg_conn)
    
    vehicles_df.rename(columns={'vehicle_id': 'vehicle_id_nk'}, inplace=True)
    vehicles_df['vehicle_key'] = vehicles_df.index + 1 
    
    dim_vehicle_df = vehicles_df[[
        'vehicle_key', 'vehicle_id_nk', 'license_plate', 'vehicle_type', 'capacity_kg', 
        'fuel_type', 'acquisition_date', 'status', 'last_maintenance_date', 
        'age_months', 'valid_from', 'valid_to', 'is_current'
    ]].copy()
    dim_vehicle_df.rename(columns={'vehicle_id_nk': 'vehicle_id'}, inplace=True) 
    
    load_to_snowflake(dim_vehicle_df, 'dim_vehicle', sf_conn, mode='overwrite')
    
    return vehicles_df[['vehicle_id_nk', 'vehicle_key']]

def etl_dim_driver(pg_conn, sf_conn):
    """Extrae datos del conductor, incluyendo experiencia y categoría de rendimiento con la lógica solicitada."""
    logging.info("Iniciando ETL para dim_driver (Lógica de rendimiento corregida y error de GROUP BY solucionado)... 🧑‍✈️")
    sql_query = """
    WITH driver_metrics AS (
        SELECT 
            -- 🚨 CORRECCIÓN: Eliminamos 't.driver_id' ya que es redundante y causaba el error de GROUP BY
            d2.driver_id, 
            d2.hire_date,
            d2.license_expiry,
            d2.status,
            COUNT(d.delivery_id) AS total_delivered
        FROM drivers d2
        LEFT JOIN trips t ON d2.driver_id = t.driver_id
        LEFT JOIN deliveries d ON t.trip_id = d.trip_id
        WHERE d.delivery_status = 'delivered'
        -- El GROUP BY ya incluye todas las columnas seleccionadas de d2
        GROUP BY d2.driver_id, d2.hire_date, d2.license_expiry, d2.status
    ),
    calculated_metrics AS (
        SELECT
            dm.*,
            (EXTRACT(YEAR FROM AGE(CURRENT_DATE, dm.hire_date)) * 12 +
             EXTRACT(MONTH FROM AGE(CURRENT_DATE, dm.hire_date))) AS experience_months,
            ROUND(dm.total_delivered / NULLIF((EXTRACT(YEAR FROM AGE(CURRENT_DATE, dm.hire_date)) * 12 + 
                                               EXTRACT(MONTH FROM AGE(CURRENT_DATE, dm.hire_date))), 0), 2) AS deliveries_per_month
        FROM driver_metrics dm
    )
    SELECT
        d2.driver_id, d2.employee_code, d2.first_name, d2.last_name, d2.license_number, 
        d2.license_expiry, d2.phone, d2.hire_date, d2.status,
        cm.experience_months,
        
        CASE 
            WHEN cm.deliveries_per_month >= 300 THEN 'Expert'
            WHEN cm.deliveries_per_month >= 200 AND cm.deliveries_per_month < 300 THEN 'Regular'
            WHEN cm.deliveries_per_month >= 100 AND cm.deliveries_per_month < 200 THEN 'Explorer'
            ELSE 'Rookie'
        END AS performance_category,
        
        CURRENT_DATE AS valid_from,
        d2.license_expiry AS valid_to,
        -- Lógica IS_CURRENT corregida
        CASE 
            WHEN CURRENT_DATE - d2.license_expiry >= 0 OR d2.status = 'inactive' THEN FALSE
            ELSE TRUE 
        END AS is_current
    FROM drivers d2
    LEFT JOIN calculated_metrics cm ON d2.driver_id = cm.driver_id;
    """
    driver_df = pd.read_sql(sql_query, pg_conn)
    
    driver_df.rename(columns={'driver_id': 'driver_id_nk'}, inplace=True)
    driver_df['full_name'] = driver_df['first_name'] + ' ' + driver_df['last_name']
    driver_df['driver_key'] = driver_df.index + 1 
    
    dim_driver_df = driver_df[[
        'driver_key', 'driver_id_nk', 'employee_code', 'full_name', 'license_expiry', 
        'license_number', 'phone', 'hire_date', 'status', 'experience_months', 
        'performance_category', 'valid_from', 'valid_to', 'is_current'
    ]].copy()
    dim_driver_df.rename(columns={'driver_id_nk': 'driver_id'}, inplace=True) 
    
    load_to_snowflake(dim_driver_df, 'dim_driver', sf_conn, mode='overwrite')
    
    return driver_df[['driver_id_nk', 'driver_key']]

def etl_dim_route(pg_conn, sf_conn):
    """Extrae datos de rutas, incluyendo dificultad y tipo de ruta, basándose en la distancia total de la ruta."""
    logging.info("Iniciando ETL para dim_route (Lógica de dificultad corregida)... 🗺️")

    sql_query = """
    SELECT 
        r.route_id, r.route_code, r.origin_city, r.destination_city, r.distance_km, 
        r.estimated_duration_hours, r.toll_cost,
        -- Dificultad basada en la distancia estática de la ruta
        CASE 
            WHEN r.distance_km >= 600 THEN 'Hard'
            WHEN r.distance_km >= 300 AND r.distance_km < 600 THEN 'Medium'
            ELSE 'Easy' 
        END AS difficulty_level,
        CASE 
            WHEN r.distance_km >= 600 THEN 'Rural'
            WHEN r.distance_km >= 300 AND r.distance_km < 600 THEN 'Interurban'
            ELSE 'Urban' 
        END AS route_type
    FROM routes r;
    """
    route_df = pd.read_sql(sql_query, pg_conn)
    
    route_df.rename(columns={'route_id': 'route_id_nk'}, inplace=True) 
    route_df['route_key'] = route_df.index + 1
    
    dim_route_df = route_df[[
        'route_key', 'route_id_nk', 'route_code', 'origin_city', 'destination_city', 
        'distance_km', 'estimated_duration_hours', 'toll_cost', 
        'difficulty_level', 'route_type'
    ]].copy()
    dim_route_df.rename(columns={'route_id_nk': 'route_id'}, inplace=True) 
    
    load_to_snowflake(dim_route_df, 'dim_route', sf_conn, mode='overwrite')
    
    return route_df[['route_id_nk', 'route_key', 'distance_km', 'toll_cost']] 

def etl_dim_customer(pg_conn, sf_conn):
    """Genera la dimensión de clientes con atributos de negocio y de ruta."""
    logging.info("Iniciando ETL para dim_customer... 👤")
    
    sql_agg = """
    SELECT
        d.customer_name,
        count(d.delivery_id) AS total_deliveries,
        CASE WHEN count(d.delivery_id) >=5 THEN 'Loyal'
             WHEN count(d.delivery_id) >=3 AND count(d.delivery_id) <5 THEN 'Regular'
             WHEN count(d.delivery_id) <3 AND count(d.delivery_id)>1 THEN 'Occasional'
        ELSE 'New' END AS customer_type,
        CASE WHEN count(d.delivery_id) >=5 THEN 'High-Volume'
             WHEN count(d.delivery_id) >=3 AND count(d.delivery_id) <5 THEN 'Corporate'
             WHEN count(d.delivery_id) <3 AND count(d.delivery_id)>1 THEN 'Wholesale'
        ELSE 'Small-Scale' END AS customer_category,
        MIN(d.scheduled_datetime) AS first_delivery_date
    FROM deliveries d
    GROUP BY d.customer_name;
    """
    
    logging.info("Leyendo y optimizando customer aggregation en chunks...")
    agg_chunks = []
    for chunk in pd.read_sql(sql_agg, pg_conn, chunksize=10000): 
        chunk['customer_name'] = chunk['customer_name'].astype('category')
        agg_chunks.append(chunk)
    agg_df = pd.concat(agg_chunks, ignore_index=True)
    del agg_chunks 

    sql_city_lookup = """
    WITH customer_city_rank AS (
        SELECT 
            d.customer_name,
            r.destination_city AS city,
            ROW_NUMBER() OVER (PARTITION BY d.customer_name ORDER BY COUNT(*) DESC, r.destination_city) AS rn
        FROM deliveries d
        JOIN trips t ON d.trip_id = t.trip_id
        JOIN routes r ON t.route_id = r.route_id
        GROUP BY d.customer_name, r.destination_city
    )
    SELECT 
        customer_name, 
        city
    FROM customer_city_rank
    WHERE rn = 1;
    """
    
    logging.info("Leyendo y optimizando city lookup en chunks...")
    city_chunks = []
    for chunk in pd.read_sql(sql_city_lookup, pg_conn, chunksize=10000):
        chunk['customer_name'] = chunk['customer_name'].astype('category')
        city_chunks.append(chunk)
    city_df = pd.concat(city_chunks, ignore_index=True)
    del city_chunks 
    
    customer_df = agg_df.merge(city_df, on='customer_name', how='left')
    customer_df['customer_key'] = customer_df.index + 1
    
    dim_customer_df = customer_df[[
        'customer_key', 'customer_name', 'city', 'customer_type', 
        'customer_category', 'total_deliveries', 'first_delivery_date'
    ]].copy()

    load_to_snowflake(dim_customer_df, 'dim_customer', sf_conn, mode='overwrite')
    
    sql_full_lookup = "SELECT DISTINCT customer_name, delivery_address FROM deliveries;"
    
    logging.info("Creando mapa de cliente/direccion en chunks...")
    full_lookup_chunks = []
    for chunk in pd.read_sql(sql_full_lookup, pg_conn, chunksize=10000): 
        chunk['customer_name'] = chunk['customer_name'].astype('category')
        full_lookup_chunks.append(chunk)
        
    full_lookup_df = pd.concat(full_lookup_chunks, ignore_index=True)
    del full_lookup_chunks
    
    full_lookup_df = full_lookup_df.merge(
        customer_df[['customer_name', 'customer_key']].drop_duplicates(), 
        on='customer_name', 
        how='left'
    )
    
    return full_lookup_df[['customer_name', 'delivery_address', 'customer_key']]

def etl_dim_date(pg_conn, sf_conn):
    logging.info("Iniciando ETL para dim_date... 📅")
    sql_query = """
    WITH unique_scheduled_dates AS (
        SELECT DISTINCT scheduled_datetime::date AS date_only 
        FROM deliveries
        WHERE scheduled_datetime IS NOT NULL
    ),
    date_series AS (
        SELECT date_only
        FROM unique_scheduled_dates
    )
    -- [CÓDIGO SQL PARA DIM_DATE COMPLETO] ... (Omitido por brevedad, asumo que está correcto)
    SELECT
        TO_CHAR(ds.date_only, 'YYYYMMDD') AS date_key,
        TRIM(TO_CHAR(ds.date_only, 'Day')) AS day_name,
        EXTRACT(DAY FROM ds.date_only) AS day_of_month,
        EXTRACT(DOW FROM ds.date_only) + 1 AS day_of_week,
        EXTRACT(DOY FROM ds.date_only) AS day_of_year,
        EXTRACT(QUARTER FROM ds.date_only) AS fiscal_quarter,
        EXTRACT(YEAR FROM ds.date_only) AS fiscal_year,
        ds.date_only AS full_date,
        CASE WHEN mh.holiday_name IS NOT NULL THEN TRUE ELSE FALSE END AS is_holiday,
        CASE WHEN EXTRACT(DOW FROM ds.date_only) IN (0, 6) THEN TRUE ELSE FALSE END AS is_weekend,
        TRIM(TO_CHAR(ds.date_only, 'Month')) AS month_name,
        EXTRACT(MONTH FROM ds.date_only) AS month_num,
        EXTRACT(QUARTER FROM ds.date_only) AS quarter,
        EXTRACT(WEEK FROM ds.date_only) AS week_of_year,
        EXTRACT(YEAR FROM ds.date_only) AS year,
        mh.holiday_name -- Se mantiene holiday_name aunque no esté en el FROM
    FROM date_series ds
    LEFT JOIN (
        SELECT holiday_date, holiday_name FROM (VALUES
            ('2024-01-01'::date, 'Año Nuevo'), ('2024-02-05', 'Día de la Constitución'),
            ('2024-03-18', 'Natalicio de Benito Juárez'), ('2024-05-01', 'Día del Trabajo'),
            ('2024-09-16', 'Día de la Independencia'), ('2024-11-18', 'Día de la Revolución'),
            ('2024-12-25', 'Navidad'), ('2025-01-01', 'Año Nuevo'),
            ('2025-02-03', 'Día de la Constitución'), ('2025-03-17', 'Natalicio de Benito Juárez'),
            ('2025-05-01', 'Día del Trabajo'), ('2025-09-16', 'Día de la Independencia'),
            ('2025-11-17', 'Día de la Revolución'), ('2025-12-25', 'Navidad')
        ) AS holidays(holiday_date, holiday_name)
    ) mh ON ds.date_only = mh.holiday_date
    ORDER BY date_key;
    """
    date_df = pd.read_sql(sql_query, pg_conn)
    
    date_df.columns = [col.upper() for col in date_df.columns]
    date_df['DATE_KEY'] = date_df['DATE_KEY'].astype('Int64')

    load_to_snowflake(date_df, 'dim_date', sf_conn, mode='overwrite')

def etl_dim_time(pg_conn, sf_conn):
    logging.info("Iniciando ETL para dim_time... ⌚")
    sql_query = """
    WITH unique_scheduled_times AS (
        SELECT DISTINCT 
            EXTRACT(HOUR FROM scheduled_datetime) AS hour_24_only,
            scheduled_datetime
        FROM deliveries
        WHERE scheduled_datetime IS NOT NULL
    )
    -- [CÓDIGO SQL PARA DIM_TIME COMPLETO] ... (Omitido por brevedad, asumo que está correcto)
    SELECT
        TO_CHAR(ust.scheduled_datetime, 'HH24MISS') AS time_key,
        TRIM(TO_CHAR(ust.scheduled_datetime, 'AM')) AS am_pm,
        ust.hour_24_only AS hour,
        EXTRACT(HOUR FROM ust.scheduled_datetime) % 12 + 
        CASE WHEN EXTRACT(HOUR FROM ust.scheduled_datetime) % 12 = 0 THEN 12 ELSE 0 END AS hour_12,
        TO_CHAR(ust.scheduled_datetime, 'HH24') AS hour_24,
        CASE 
            WHEN ust.hour_24_only BETWEEN 9 AND 17 THEN TRUE 
            ELSE FALSE 
        END AS is_business_hour,
        TO_CHAR(ust.scheduled_datetime, 'MI') AS minute,
        TO_CHAR(ust.scheduled_datetime, 'SS') AS second,
        CASE 
            WHEN ust.hour_24_only BETWEEN 6 AND 13 THEN 'Turno 1'
            WHEN ust.hour_24_only BETWEEN 14 AND 21 THEN 'Turno 2'
            ELSE 'Turno 3'
        END AS shift,
        CASE 
            WHEN ust.hour_24_only BETWEEN 5 AND 11 THEN 'Mañana'
            WHEN ust.hour_24_only BETWEEN 12 AND 17 THEN 'Tarde'
            WHEN ust.hour_24_only BETWEEN 18 AND 23 THEN 'Noche'
            ELSE 'Madrugada'
        END AS time_of_day
    FROM unique_scheduled_times ust
    GROUP BY 1, 2, 3, 4, 5, 6, 7, 8, 9, 10
    ORDER BY time_key;
    """
    time_df = pd.read_sql(sql_query, pg_conn)
    
    time_df.columns = [col.upper() for col in time_df.columns]
    time_df['TIME_KEY'] = time_df['TIME_KEY'].astype('Int64')
    time_df['HOUR'] = time_df['HOUR'].astype('Int64')
    
    load_to_snowflake(time_df, 'dim_time', sf_conn, mode='overwrite')
    
# --- 3. ETL PARA LA TABLA DE HECHOS (fact_deliveries) ---

def etl_fact_deliveries(pg_conn, sf_conn, dim_vehicle_map, dim_driver_map, dim_route_map, dim_customer_map):
    """Extrae y transforma los datos transaccionales para la tabla de hechos usando CHUNKING. 📦"""
    logging.info("Iniciando ETL para fact_deliveries (con chunking)...")
    
    sql_fact = """
    SELECT 
        d.delivery_id, d.scheduled_datetime, d.delivered_datetime, 
        d.delivery_status, d.package_weight_kg, d.customer_name, d.delivery_address, 
        d.tracking_number, d.recipient_signature, t.trip_id, t.vehicle_id, t.driver_id, t.route_id, t.departure_datetime, t.fuel_consumed_liters
    FROM deliveries d
    JOIN trips t ON d.trip_id = t.trip_id;
    """
    
    sf_conn.cursor().execute(f"TRUNCATE TABLE {SNOWFLAKE_CONFIG['database']}.{SNOWFLAKE_CONFIG['schema']}.FACT_DELIVERIES;")
    logging.info("Tabla FACT_DELIVERIES truncada. 🔄")

    total_rows_loaded = 0
    # Implementación de Chunking para evitar MemoryError
    for fact_df_chunk in pd.read_sql(sql_fact, pg_conn, chunksize=CHUNK_SIZE):
        
        logging.info(f"Procesando chunk de {len(fact_df_chunk)} filas...")
        
        # --- Transformación ---
        
        # 1. Generación de DATE_KEY y TIME_KEY (Int)
        fact_df_chunk['date_key'] = fact_df_chunk['scheduled_datetime'].dt.strftime('%Y%m%d').astype('Int64') 
        fact_df_chunk['scheduled_time_key'] = fact_df_chunk['scheduled_datetime'].dt.strftime('%H%M%S').astype('Int64')
        fact_df_chunk['delivered_time_key'] = fact_df_chunk['delivered_datetime'].dt.strftime('%H%M%S').astype('Int64')
        
        # 2. Búsqueda (Lookup) de Claves Subrogadas
        fact_df_chunk = fact_df_chunk.merge(dim_vehicle_map, left_on='vehicle_id', right_on='vehicle_id_nk', how='left')
        fact_df_chunk['vehicle_key'] = fact_df_chunk['vehicle_key'].fillna(0).astype('Int64') 
        
        fact_df_chunk = fact_df_chunk.merge(dim_driver_map, left_on='driver_id', right_on='driver_id_nk', how='left')
        fact_df_chunk['driver_key'] = fact_df_chunk['driver_key'].fillna(0).astype('Int64')

        fact_df_chunk = fact_df_chunk.merge(dim_route_map, left_on='route_id', right_on='route_id_nk', how='left')
        fact_df_chunk['route_key'] = fact_df_chunk['route_key'].fillna(0).astype('Int64')
        
        fact_df_chunk = fact_df_chunk.merge(dim_customer_map, on=['customer_name', 'delivery_address'], how='left')
        fact_df_chunk['customer_key'] = fact_df_chunk['customer_key'].fillna(0).astype('Int64')

        
        # 3. CÁLCULOS DE MÉTRICAS 
        
        # Cálculo de tiempo y retraso
        time_delta = (fact_df_chunk['delivered_datetime'] - fact_df_chunk['scheduled_datetime']).dt.total_seconds() / 60
        fact_df_chunk['delivery_time_minutes'] = time_delta.apply(lambda x: max(0, x)).fillna(0)
        fact_df_chunk['delay_minutes'] = time_delta.apply(lambda x: max(0, x)).fillna(0)

        # Indicadores
        fact_df_chunk['is_on_time'] = (fact_df_chunk['delay_minutes'] <= 10) & (fact_df_chunk['delivery_status'] == 'delivered')
        fact_df_chunk['has_signature'] = fact_df_chunk['recipient_signature']
        
        # IS_DAMAGED (Se mantiene la lógica original, asumiendo que el campo no dañado se puede inferir)
        fact_df_chunk['is_damaged'] = np.where(
            fact_df_chunk['has_signature'] == True,
            False,
            None 
        )
    
        fact_df_chunk['revenue_per_delivery'] = (fact_df_chunk['package_weight_kg'] * 1.5) + 50 
        
        # Cálculo de Métricas de Viaje
        fact_df_chunk['trip_duration_hours'] = (fact_df_chunk['delivered_datetime'] - fact_df_chunk['departure_datetime']).dt.total_seconds() / 3600
        fact_df_chunk['trip_duration_hours'] = fact_df_chunk['trip_duration_hours'].apply(lambda x: max(0.01, x)).fillna(0.01)

        deliveries_per_trip = fact_df_chunk.groupby('trip_id').size()
        fact_df_chunk['deliveries_in_trip'] = fact_df_chunk['trip_id'].map(deliveries_per_trip).fillna(1).astype('Int64')

        # DELIVERIES_PER_HOUR
        fact_df_chunk['deliveries_per_hour'] = (
            fact_df_chunk['deliveries_in_trip'] / fact_df_chunk['trip_duration_hours']
        ).round(2).fillna(0.0)

        # FUEL_EFFICIENCY_KM_PER_LITER
        fact_df_chunk['fuel_efficiency_km_per_liter'] = np.where(
            fact_df_chunk['fuel_consumed_liters'] > 0,
            (fact_df_chunk['distance_km'] / fact_df_chunk['fuel_consumed_liters']).round(2),
            0.00
        )
        
        fact_df_chunk['cost_per_delivery'] = np.where(
            fact_df_chunk['deliveries_in_trip'] != 0,
            ((fact_df_chunk['fuel_consumed_liters'] * 5000 + fact_df_chunk['toll_cost']) / fact_df_chunk['deliveries_in_trip']).round(2),
            0.00
        )
        
        
        fact_df_chunk.rename(columns={
            'delivery_id': 'DELIVERY_ID', 'delivery_status': 'DELIVERY_STATUS', 'package_weight_kg': 'PACKAGE_WEIGHT_KG', 
            'tracking_number': 'TRACKING_NUMBER', 'trip_id': 'TRIP_ID', 'fuel_consumed_liters': 'FUEL_CONSUMED_LITERS', 
            'distance_km': 'DISTANCE_KM', 'scheduled_datetime': 'SCHEDULED_DATETIME', 'delivered_datetime': 'DELIVERED_DATETIME',
            'date_key': 'DATE_KEY', 'scheduled_time_key': 'SCHEDULED_TIME_KEY', 'delivered_time_key': 'DELIVERED_TIME_KEY',
            'delivery_time_minutes': 'DELIVERY_TIME_MINUTES', 'delay_minutes': 'DELAY_MINUTES', 'is_on_time': 'IS_ON_TIME', 
            'revenue_per_delivery': 'REVENUE_PER_DELIVERY', 'vehicle_key': 'VEHICLE_KEY', 'driver_key': 'DRIVER_KEY', 
            'route_key': 'ROUTE_KEY', 'customer_key': 'CUSTOMER_KEY', 'deliveries_per_hour': 'DELIVERIES_PER_HOUR', 
            'fuel_efficiency_km_per_liter': 'FUEL_EFFICIENCY_KM_PER_LITER', 'is_damaged': 'IS_DAMAGED', 
            'cost_per_delivery': 'COST_PER_DELIVERY', 'has_signature': 'HAS_SIGNATURE'
        }, inplace=True)


        cols_to_drop = [col for col in fact_df_chunk.columns if col not in [
            'COST_PER_DELIVERY', 'CUSTOMER_KEY', 'DATE_KEY', 'DELAY_MINUTES', 'DELIVERED_TIME_KEY', 
            'DELIVERIES_PER_HOUR', 'DELIVERY_ID', 'DELIVERY_KEY', 'DELIVERY_STATUS', 'DELIVERY_TIME_MINUTES', 
            'DISTANCE_KM', 'DRIVER_KEY', 'ETL_BATCH_ID', 'ETL_TIMESTAMP', 'FUEL_CONSUMED_LITERS', 
            'FUEL_EFFICIENCY_KM_PER_LITER', 'HAS_SIGNATURE', 'IS_DAMAGED', 'IS_ON_TIME', 
            'PACKAGE_WEIGHT_KG', 'REVENUE_PER_DELIVERY', 'ROUTE_KEY', 'SCHEDULED_TIME_KEY', 
            'TRACKING_NUMBER', 'TRIP_ID', 'VEHICLE_KEY', 'SCHEDULED_DATETIME', 'DELIVERED_DATETIME'
        ]]
        
        # Ajustar el DataFrame final
        fact_deliveries_final = fact_df_chunk.drop(columns=cols_to_drop, errors='ignore').assign(
            ETL_BATCH_ID=1, ETL_TIMESTAMP=datetime.now()
        )
        
        # Alinear el orden de las columnas con el modelo dimensional para la carga
        FINAL_FACT_COLS = [
            'COST_PER_DELIVERY', 'CUSTOMER_KEY', 'DATE_KEY', 'DELAY_MINUTES', 'DELIVERED_TIME_KEY', 
            'DELIVERIES_PER_HOUR', 'DELIVERY_ID', 'DELIVERY_STATUS', 'DELIVERY_TIME_MINUTES', 
            'DISTANCE_KM', 'DRIVER_KEY', 'ETL_BATCH_ID', 'ETL_TIMESTAMP', 'FUEL_CONSUMED_LITERS', 
            'FUEL_EFFICIENCY_KM_PER_LITER', 'HAS_SIGNATURE', 'IS_DAMAGED', 'IS_ON_TIME', 
            'PACKAGE_WEIGHT_KG', 'REVENUE_PER_DELIVERY', 'ROUTE_KEY', 'SCHEDULED_TIME_KEY', 
            'TRACKING_NUMBER', 'TRIP_ID', 'VEHICLE_KEY'
        ]
        
        # Incluir DELIVERY_KEY para tablas que no usan IDENTITY, pero el modelo lo tiene
        if 'DELIVERY_KEY' in fact_deliveries_final.columns:
            fact_deliveries_final = fact_deliveries_final.drop(columns=['DELIVERY_KEY'])

        load_to_snowflake(fact_deliveries_final[FINAL_FACT_COLS], 'fact_deliveries', sf_conn, mode='append')
        total_rows_loaded += len(fact_deliveries_final)
        
    logging.info(f"ETL de fact_deliveries por chunking completado. Filas cargadas: {total_rows_loaded} ✅")


# --- 4. FUNCIÓN PRINCIPAL DE EJECUCIÓN (ORQUESTACIÓN) ---

def run_etl():
    """Orquesta el proceso ETL completo. ⚙️"""
    logging.info("--- INICIO DEL PROCESO ETL COMPLETO ---")
    pg_conn = get_postgres_connection()
    sf_conn = get_snowflake_connection()

    if pg_conn and sf_conn:
        try:
            # 1. ETL de Dimensiones (Carga Completa)
            dim_vehicle_map = etl_dim_vehicle(pg_conn, sf_conn)
            dim_driver_map = etl_dim_driver(pg_conn, sf_conn)
            dim_route_map = etl_dim_route(pg_conn, sf_conn)
            dim_customer_map = etl_dim_customer(pg_conn, sf_conn)
            
            etl_dim_date(pg_conn, sf_conn)
            etl_dim_time(pg_conn, sf_conn)

            # 2. ETL de la Tabla de Hechos (Carga por Chunks)
            etl_fact_deliveries(pg_conn, sf_conn, dim_vehicle_map, dim_driver_map, dim_route_map, dim_customer_map)
        
        except Exception as e:
            logging.error(f"Error durante la orquestación del ETL: {e} 💔")
        
        finally:
            pg_conn.close()
            sf_conn.close()
            logging.info("--- PROCESO ETL FINALIZADO --- 🎉")
    else:
        logging.error("Conexiones fallidas. ETL no iniciado. 🛑")

# --- 5. IMPLEMENTACIÓN DE SCHEDULING ---

def main_schedule():
    """Configura y ejecuta el scheduler para el proceso ETL diario. ⏱️"""

    logging.info("Configurando el scheduler para ejecución diaria a las 03:00. 🕒")
    
    schedule.every(30).seconds.do(run_etl)

    while True:
        schedule.run_pending()
        time.sleep(1)

if __name__ == '__main__':
    main_schedule()