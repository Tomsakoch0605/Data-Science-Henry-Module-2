import pandas as pd
import psycopg2
import snowflake.connector
from io import StringIO
from datetime import datetime
import logging
from snowflake.connector.pandas_tools import write_pandas 
import numpy as np 

# Configuración de Logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

# --- CONFIGURACIONES (MANTENIDAS) ---
POSTGRES_CONFIG = {
    "host": "localhost",
    "port": 5432,
    "dbname": "FleetLogixDB",
    "user": "postgres",
    "password": "Aceptamos01."
}

SNOWFLAKE_CONFIG = {
    'user': 'alejandrocarrillo',
    'password': 'Estreptococo01',
    'account': 'KUPBYQT-CBC86003',
    'warehouse': 'FLEETLOGIX_WH',
    'database': 'FLEETLOGIX_DW',
    'schema': 'ANALYTICS',
    'role': 'ACCOUNTADMIN'
}

CHUNK_SIZE = 50000 

# --- 1. CONEXIÓN Y UTILIDADES ---

def get_postgres_connection():
    """Establece la conexión a la base de datos PostgreSQL."""
    try:
        conn = psycopg2.connect(**POSTGRES_CONFIG)
        logging.info("Conexión a PostgreSQL exitosa.")
        return conn
    except Exception as e:
        logging.error(f"Error de conexión a PostgreSQL: {e}")
        return None

def load_to_snowflake(df, table_name, sf_conn, mode='overwrite'):
    """Carga un DataFrame de Pandas a una tabla de Snowflake usando write_pandas.
       Incluye FIX para 'datetime64[D]' y manejo de nulos."""
    
    try:
        sf_table_name = table_name.upper()
        
        # 1. Convertir los nombres de columna del DataFrame a MAYÚSCULAS
        df.columns = [col.upper() for col in df.columns]
        
        # 2. FIX 1: Manejo de tipos de datos para evitar 'datetime64[D]' y errores de nulos en tipos numéricos.
        for col in df.columns:
            # Si el tipo de la columna es una fecha o fecha/hora
            if df[col].dtype.kind == 'M': 
                # Convertir a datetime64[ns] primero para uniformidad
                df[col] = pd.to_datetime(df[col], errors='coerce')
                
                # Forzar a string en un formato estándar (fecha o timestamp) para evitar errores de write_pandas.
                if 'DATE' in col and col != 'DATE_KEY':
                    # Formato solo fecha para columnas de dimensión de fecha
                    df[col] = df[col].dt.strftime('%Y-%m-%d').replace('<NA>', None) 
                else:
                    # Formato timestamp para el resto (o fecha/hora)
                    df[col] = df[col].dt.strftime('%Y-%m-%d %H:%M:%S').replace('<NA>', None)
            
            # Manejar nulos en tipos numéricos (Int/Float)
            if pd.api.types.is_numeric_dtype(df[col]) and df[col].isnull().any():
                # Convertir nulos de Pandas/Numpy a None (Python null) para Snowflake
                if df[col].dtype.kind in ('i', 'f'): 
                    df[col] = df[col].replace({np.nan: None})
            
        # 3. TRUNCATE si el modo es 'overwrite'
        if mode == 'overwrite':
            sf_conn.cursor().execute(f"TRUNCATE TABLE {SNOWFLAKE_CONFIG['database']}.{SNOWFLAKE_CONFIG['schema']}.{sf_table_name};")
        
        # 4. Cargar los datos usando write_pandas
        success, n_chunks, n_rows, _ = write_pandas(
            conn=sf_conn,
            df=df,
            table_name=sf_table_name,
            database=SNOWFLAKE_CONFIG['database'],
            schema=SNOWFLAKE_CONFIG['schema'],
            chunk_size=50000,
            overwrite=False, # Siempre False, controlamos TRUNCATE/APPEND manualmente
            auto_create_table=False,
            quote_identifiers=False 
        )
        
        if success:
             logging.info(f"DataFrame cargado a la tabla {sf_table_name}. Modo: {mode.upper()}. Filas cargadas: {n_rows}")
             return True
        else:
             logging.error(f"Error en write_pandas para {sf_table_name}. Carga no exitosa.")
             return False

    except Exception as e:
        logging.error(f"Error fatal al cargar a Snowflake en {sf_table_name}: {e}")
        return False

# --- 2. ETL DE DIMENSIONES ---

def etl_dim_vehicle(pg_conn, sf_conn):
    """Extrae datos de vehículos e incluye todos los campos SCD y de mantenimiento."""
    logging.info("Iniciando ETL para dim_vehicle...")
    
    sql_query_vehicles = """
    WITH latest_maint AS (
        SELECT 
            vehicle_id, 
            MAX(maintenance_date) AS last_maintenance_date,
            MAX(next_maintenance_date) AS next_maintenance_date_scd,
            MAX(maintenance_date) AS valid_from_scd
        FROM maintenance
        GROUP BY vehicle_id
    )
    SELECT 
        v.vehicle_id, 
        v.license_plate, 
        v.vehicle_type, 
        v.capacity_kg, 
        v.fuel_type, 
        v.acquisition_date, 
        v.status,
        lm.last_maintenance_date,
        -- Campos calculados (Tu Query)
        EXTRACT(YEAR FROM AGE(CURRENT_DATE, v.acquisition_date)) * 12 + 
        EXTRACT(MONTH FROM AGE(CURRENT_DATE, v.acquisition_date)) AS age_months,
        lm.valid_from_scd AS valid_from,
        lm.next_maintenance_date_scd AS valid_to,
        CASE WHEN CURRENT_DATE - lm.next_maintenance_date_scd >= 0 THEN FALSE ELSE TRUE END AS is_current
    FROM vehicles v
    LEFT JOIN latest_maint lm ON v.vehicle_id = lm.vehicle_id;
    """
    vehicles_df = pd.read_sql(sql_query_vehicles, pg_conn)
    
    vehicles_df.rename(columns={'vehicle_id': 'vehicle_id_nk'}, inplace=True)
    vehicles_df['vehicle_key'] = vehicles_df.index + 1 
    
    # FIX: Usar .copy() para evitar SettingWithCopyWarning
    dim_vehicle_df = vehicles_df[[
        'vehicle_key', 'vehicle_id_nk', 'license_plate', 'vehicle_type', 'capacity_kg', 
        'fuel_type', 'acquisition_date', 'status', 'last_maintenance_date', 
        'age_months', 'valid_from', 'valid_to', 'is_current'
    ]].copy()
    dim_vehicle_df.rename(columns={'vehicle_id_nk': 'vehicle_id'}, inplace=True) 
    
    load_to_snowflake(dim_vehicle_df, 'dim_vehicle', sf_conn, mode='overwrite')
    
    return vehicles_df[['vehicle_id_nk', 'vehicle_key']]

def etl_dim_driver(pg_conn, sf_conn):
    """Extrae datos de conductores, incluyendo métricas y campos SCD."""
    logging.info("Iniciando ETL para dim_driver...")
    
    sql_query = """
    WITH driver_metrics AS (
        SELECT 
            t.driver_id,
            count(d.delivery_id) AS total_delivered,
            d2.hire_date,
            d2.license_expiry
        FROM deliveries d
        LEFT JOIN trips t ON d.trip_id = t.trip_id
        LEFT JOIN drivers d2 ON t.driver_id = d2.driver_id
        WHERE d.delivery_status = 'delivered'
        GROUP BY t.driver_id, d2.hire_date, d2.license_expiry
    )
    SELECT
        d2.driver_id, d2.employee_code, d2.first_name, d2.last_name, d2.license_number, 
        d2.license_expiry, d2.phone, d2.hire_date, d2.status,
        -- Campos calculados
        (EXTRACT(YEAR FROM AGE(CURRENT_DATE, dm.hire_date)) * 12 +
        EXTRACT(MONTH FROM AGE(CURRENT_DATE, dm.hire_date))) AS experience_months,
        
        CASE 
            WHEN dm.total_delivered / NULLIF((EXTRACT(YEAR FROM AGE(CURRENT_DATE, dm.hire_date)) * 12 + EXTRACT(MONTH FROM AGE(CURRENT_DATE, dm.hire_date))), 0) >= 300 THEN 'Expert'
            WHEN dm.total_delivered / NULLIF((EXTRACT(YEAR FROM AGE(CURRENT_DATE, dm.hire_date)) * 12 + EXTRACT(MONTH FROM AGE(CURRENT_DATE, dm.hire_date))), 0) >= 200 THEN 'Regular'
            WHEN dm.total_delivered / NULLIF((EXTRACT(YEAR FROM AGE(CURRENT_DATE, dm.hire_date)) * 12 + EXTRACT(MONTH FROM AGE(CURRENT_DATE, dm.hire_date))), 0) >= 100 THEN 'Explorer'
            ELSE 'Rookie'
        END AS performance_category,
        
        CURRENT_DATE AS valid_from,
        d2.license_expiry AS valid_to,
        CASE WHEN CURRENT_DATE - d2.license_expiry >= 0 THEN FALSE ELSE TRUE END AS is_current
    FROM drivers d2
    LEFT JOIN driver_metrics dm ON d2.driver_id = dm.driver_id;
    """
    driver_df = pd.read_sql(sql_query, pg_conn)
    
    driver_df.rename(columns={'driver_id': 'driver_id_nk'}, inplace=True)
    driver_df['full_name'] = driver_df['first_name'] + ' ' + driver_df['last_name']
    driver_df['driver_key'] = driver_df.index + 1 
    
    # FIX: Usar .copy() para evitar SettingWithCopyWarning
    dim_driver_df = driver_df[[
        'driver_key', 'driver_id_nk', 'employee_code', 'full_name', 'license_expiry', 
        'license_number', 'phone', 'hire_date', 'status', 'experience_months', 
        'performance_category', 'valid_from', 'valid_to', 'is_current'
    ]].copy()
    dim_driver_df.rename(columns={'driver_id_nk': 'driver_id'}, inplace=True) 
    
    load_to_snowflake(dim_driver_df, 'dim_driver', sf_conn, mode='overwrite')
    
    return driver_df[['driver_id_nk', 'driver_key']]

def etl_dim_route(pg_conn, sf_conn):
    """Extrae datos de rutas, incluyendo DIFFICULTY_LEVEL y ROUTE_TYPE."""
    logging.info("Iniciando ETL para dim_route...")
    
    sql_query = """
    WITH route_metrics AS (
        SELECT 
            r.route_id,
            SUM(r.distance_km) AS total_distance,
            CASE 
                WHEN SUM(r.distance_km) >= 1000 THEN 'Hard'
                WHEN SUM(r.distance_km) >= 500 AND SUM(r.distance_km) < 1000 THEN 'Medium'
                ELSE 'Easy' 
            END AS difficulty_level,
            CASE 
                WHEN SUM(r.distance_km) >= 1000 THEN 'Rural'
                WHEN SUM(r.distance_km) >= 500 AND SUM(r.distance_km) < 1000 THEN 'Interurban'
                ELSE 'Urban' 
            END AS route_type
        FROM routes r 
        GROUP BY r.route_id
    )
    SELECT 
        r.route_id, r.route_code, r.origin_city, r.destination_city, r.distance_km, 
        r.estimated_duration_hours, r.toll_cost, rm.difficulty_level, rm.route_type
    FROM routes r
    LEFT JOIN route_metrics rm ON r.route_id = rm.route_id;
    """
    route_df = pd.read_sql(sql_query, pg_conn)
    
    route_df.rename(columns={'route_id': 'route_id_nk'}, inplace=True) 
    route_df['route_key'] = route_df.index + 1
    
    # FIX: Usar .copy() para evitar SettingWithCopyWarning
    dim_route_df = route_df[[
        'route_key', 'route_id_nk', 'route_code', 'origin_city', 'destination_city', 
        'distance_km', 'estimated_duration_hours', 'toll_cost', 
        'difficulty_level', 'route_type'
    ]].copy()
    dim_route_df.rename(columns={'route_id_nk': 'route_id'}, inplace=True) 
    
    load_to_snowflake(dim_route_df, 'dim_route', sf_conn, mode='overwrite')
    
    # CAMBIO CRUCIAL 1: Devolver 'toll_cost' para el cálculo de COST_PER_DELIVERY
    return route_df[['route_id_nk', 'route_key', 'distance_km', 'toll_cost']] 

def etl_dim_customer(pg_conn, sf_conn):
    """Genera la dimensión de clientes con atributos de negocio y de ruta.
       Incluye FIX 3: Chunking y optimización de tipos para evitar MemoryError."""
    logging.info("Iniciando ETL para dim_customer...")
    
    # 1. Query de Agregación de Clientes (Attributes: Type, Category, First Date)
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
    
    # --- FIX 3.1: Leer sql_agg en chunks y optimizar (Pandas MemoryError) ---
    logging.info("Leyendo y optimizando customer aggregation en chunks...")
    agg_chunks = []
    
    # Usamos chunksize para manejar la memoria en el cliente y forzar cursor de servidor en Postgres
    for chunk in pd.read_sql(sql_agg, pg_conn, chunksize=10000): 
        # Apply optimization early to reduce memory footprint
        chunk['customer_name'] = chunk['customer_name'].astype('category')
        chunk['customer_type'] = chunk['customer_type'].astype('category')
        chunk['customer_category'] = chunk['customer_category'].astype('category')
        agg_chunks.append(chunk)
        
    # FIX: Eliminar .drop_duplicates() ya que el SQL ya lo garantiza y evitó el ArrayMemoryError previo.
    agg_df = pd.concat(agg_chunks, ignore_index=True)
    del agg_chunks # Liberar memoria

    # 2. Obtener la Ciudad (Most frequent Destination City por cliente)
    sql_city_lookup = """
    WITH customer_city_rank AS (
        SELECT 
            d.customer_name,
            r.destination_city AS city,
            COUNT(*) AS delivery_count,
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
    
    # --- FIX 3.2: Leer sql_city_lookup en chunks y optimizar (Soluciona el último ArrayMemoryError) ---
    logging.info("Leyendo y optimizando city lookup en chunks...")
    city_chunks = []
    
    for chunk in pd.read_sql(sql_city_lookup, pg_conn, chunksize=10000):
        # Apply optimization early
        chunk['customer_name'] = chunk['customer_name'].astype('category')
        chunk['city'] = chunk['city'].astype('category')
        city_chunks.append(chunk)
        
    # FIX: Eliminar .drop_duplicates() para evitar el ArrayMemoryError.
    city_df = pd.concat(city_chunks, ignore_index=True)
    del city_chunks # Liberar memoria
    
    # 3. Merge y Creación de Clave Subrogada
    customer_df = agg_df.merge(city_df, on='customer_name', how='left')
    customer_df['customer_key'] = customer_df.index + 1
    
    # 4. Carga de la dimensión
    dim_customer_df = customer_df[[
        'customer_key', 'customer_name', 'city', 'customer_type', 
        'customer_category', 'total_deliveries', 'first_delivery_date'
    ]].copy() # Usamos copy al final para asegurar que es un DataFrame independiente

    load_to_snowflake(dim_customer_df, 'dim_customer', sf_conn, mode='overwrite')
    
    # 5. Crear el mapa de lookup para el Fact 
    sql_full_lookup = "SELECT DISTINCT customer_name, delivery_address FROM deliveries;"
    
    # --- FIX 3.3: Chunking para el lookup (Evita OutOfMemory en PostgreSQL y en Pandas) ---
    logging.info("Creando mapa de cliente/direccion en chunks...")
    full_lookup_chunks = []
    
    # pd.read_sql con chunksize usa un cursor de servidor para evitar cargar todo en la memoria de Postgres
    for chunk in pd.read_sql(sql_full_lookup, pg_conn, chunksize=10000): 
        # Optimizamos también este DataFrame antes de concatenar
        chunk['customer_name'] = chunk['customer_name'].astype('category')
        chunk['delivery_address'] = chunk['delivery_address'].astype('category')
        full_lookup_chunks.append(chunk)
        
    # FIX: Eliminar .drop_duplicates() y confiar en el DISTINCT de SQL
    full_lookup_df = pd.concat(full_lookup_chunks, ignore_index=True)
    
    # Liberar memoria de los chunks intermedios
    del full_lookup_chunks
    
    full_lookup_df = full_lookup_df.merge(
        customer_df[['customer_name', 'customer_key']].drop_duplicates(), 
        on='customer_name', 
        how='left'
    )
    
    return full_lookup_df[['customer_name', 'delivery_address', 'customer_key']]


def etl_dim_date(pg_conn, sf_conn):
    """Genera la dimensión de fechas a partir de todas las scheduled_datetime únicas."""
    logging.info("Iniciando ETL para dim_date...")

    sql_query = """
    WITH unique_scheduled_dates AS (
        SELECT DISTINCT scheduled_datetime::date AS date_only 
        FROM deliveries
        WHERE scheduled_datetime IS NOT NULL
    ),
    date_series AS (
        SELECT date_only
        FROM unique_scheduled_dates
    ),
    mexican_holidays AS (
        SELECT holiday_date, holiday_name
        FROM (VALUES
            ('2024-01-01'::date, 'Año Nuevo'), ('2024-02-05', 'Día de la Constitución'),
            ('2024-03-18', 'Natalicio de Benito Juárez'), ('2024-05-01', 'Día del Trabajo'),
            ('2024-09-16', 'Día de la Independencia'), ('2024-11-18', 'Día de la Revolución'),
            ('2024-12-25', 'Navidad'), ('2025-01-01', 'Año Nuevo'),
            ('2025-02-03', 'Día de la Constitución'), ('2025-03-17', 'Natalicio de Benito Juárez'),
            ('2025-05-01', 'Día del Trabajo'), ('2025-09-16', 'Día de la Independencia'),
            ('2025-11-17', 'Día de la Revolución'), ('2025-12-25', 'Navidad')
        ) AS holidays(holiday_date, holiday_name)
    )
    SELECT
        TO_CHAR(ds.date_only, 'YYYYMMDD') AS date_key,
        TRIM(TO_CHAR(ds.date_only, 'Day')) AS day_name,
        EXTRACT(DAY FROM ds.date_only) AS day_of_month,
        EXTRACT(DOW FROM ds.date_only) + 1 AS day_of_week,
        EXTRACT(DOY FROM ds.date_only) AS day_of_year,
        EXTRACT(QUARTER FROM ds.date_only) AS fiscal_quarter,
        EXTRACT(YEAR FROM ds.date_only) AS fiscal_year,
        ds.date_only AS full_date,
        mh.holiday_name AS holiday_name,
        CASE WHEN mh.holiday_name IS NOT NULL THEN TRUE ELSE FALSE END AS is_holiday,
        CASE WHEN EXTRACT(DOW FROM ds.date_only) IN (0, 6) THEN TRUE ELSE FALSE END AS is_weekend,
        TRIM(TO_CHAR(ds.date_only, 'Month')) AS month_name,
        EXTRACT(MONTH FROM ds.date_only) AS month_num,
        EXTRACT(QUARTER FROM ds.date_only) AS quarter,
        EXTRACT(WEEK FROM ds.date_only) AS week_of_year,
        EXTRACT(YEAR FROM ds.date_only) AS year
    FROM date_series ds
    LEFT JOIN mexican_holidays mh ON ds.date_only = mh.holiday_date
    ORDER BY date_key;
    """
    date_df = pd.read_sql(sql_query, pg_conn)
    
    date_df.columns = [col.upper() for col in date_df.columns]
    date_df['DATE_KEY'] = date_df['DATE_KEY'].astype('Int64')

    load_to_snowflake(date_df, 'dim_date', sf_conn, mode='overwrite')


def etl_dim_time(pg_conn, sf_conn):
    """Genera la dimensión de tiempo a partir de todas las scheduled_datetime únicas (solo la hora)."""
    logging.info("Iniciando ETL para dim_time...")

    sql_query = """
    WITH unique_scheduled_times AS (
        SELECT DISTINCT 
            EXTRACT(HOUR FROM scheduled_datetime) AS hour_24_only,
            scheduled_datetime
        FROM deliveries
        WHERE scheduled_datetime IS NOT NULL
    )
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
    """Extrae y transforma los datos transaccionales para la tabla de hechos usando CHUNKING."""
    logging.info("Iniciando ETL para fact_deliveries (con chunking)...")
    
    sql_fact = """
    SELECT 
        d.delivery_id, d.scheduled_datetime, d.delivered_datetime, 
        d.delivery_status, d.package_weight_kg, d.customer_name, d.delivery_address, 
        d.tracking_number, d.recipient_signature,
        t.trip_id, t.vehicle_id, t.driver_id, t.route_id, t.departure_datetime, t.fuel_consumed_liters
    FROM deliveries d
    JOIN trips t ON d.trip_id = t.trip_id;
    """
    
    # TRUNCATE DE FACT SE HACE ANTES DEL LOOP DE CHUNKING
    sf_conn.cursor().execute(f"TRUNCATE TABLE {SNOWFLAKE_CONFIG['database']}.{SNOWFLAKE_CONFIG['schema']}.FACT_DELIVERIES;")
    logging.info("Tabla FACT_DELIVERIES truncada.")

    # Implementación de Chunking para evitar MemoryError
    for fact_df_chunk in pd.read_sql(sql_fact, pg_conn, chunksize=CHUNK_SIZE):
        
        logging.info(f"Procesando chunk de {len(fact_df_chunk)} filas...")
        
        # --- Transformación ---
        
        # 1. Generación de DATE_KEY y TIME_KEY (Int)
        fact_df_chunk['date_key'] = fact_df_chunk['scheduled_datetime'].dt.strftime('%Y%m%d').astype('Int64') 
        fact_df_chunk['scheduled_time_key'] = fact_df_chunk['scheduled_datetime'].dt.strftime('%H%M%S').astype('Int64')
        fact_df_chunk['delivered_time_key'] = fact_df_chunk['delivered_datetime'].dt.strftime('%H%M%S').astype('Int64')
        
        # 2. Cálculo de Métricas Básicas
        fact_df_chunk['delivery_time_minutes'] = (fact_df_chunk['delivered_datetime'] - fact_df_chunk['scheduled_datetime']).dt.total_seconds() / 60
        fact_df_chunk['delivery_time_minutes'] = fact_df_chunk['delivery_time_minutes'].apply(lambda x: max(0, x)).fillna(0)
        
        fact_df_chunk['delay_minutes'] = (fact_df_chunk['delivered_datetime'] - fact_df_chunk['scheduled_datetime']).dt.total_seconds() / 60
        fact_df_chunk['delay_minutes'] = fact_df_chunk['delay_minutes'].apply(lambda x: max(0, x)).fillna(0)

        fact_df_chunk['is_on_time'] = (fact_df_chunk['delay_minutes'] <= 10) & (fact_df_chunk['delivery_status'] == 'delivered')
        fact_df_chunk['revenue_per_delivery'] = (fact_df_chunk['package_weight_kg'] * 1.5) + 50 
        
        # 3. Búsqueda (Lookup) de Claves Subrogadas
        fact_df_chunk = fact_df_chunk.merge(dim_vehicle_map, left_on='vehicle_id', right_on='vehicle_id_nk', how='left')
        fact_df_chunk['vehicle_key'] = fact_df_chunk['vehicle_key'].fillna(0).astype('Int64') 
        
        fact_df_chunk = fact_df_chunk.merge(dim_driver_map, left_on='driver_id', right_on='driver_id_nk', how='left')
        fact_df_chunk['driver_key'] = fact_df_chunk['driver_key'].fillna(0).astype('Int64')

        # La ruta merge trae distance_km y toll_cost (CAMBIO 1)
        fact_df_chunk = fact_df_chunk.merge(dim_route_map, left_on='route_id', right_on='route_id_nk', how='left')
        fact_df_chunk['route_key'] = fact_df_chunk['route_key'].fillna(0).astype('Int64')
        
        # Merge de cliente
        fact_df_chunk = fact_df_chunk.merge(dim_customer_map, on=['customer_name', 'delivery_address'], how='left')
        fact_df_chunk['customer_key'] = fact_df_chunk['customer_key'].fillna(0).astype('Int64')

        
        # 4. CÁLCULOS DE LOS CAMPOS FALTANTES (CAMBIO CRUCIAL 2)
        
        # Duración del viaje (aproximación, usando la entrega actual como punto final)
        fact_df_chunk['trip_duration_hours'] = (fact_df_chunk['delivered_datetime'] - fact_df_chunk['departure_datetime']).dt.total_seconds() / 3600
        fact_df_chunk['trip_duration_hours'] = fact_df_chunk['trip_duration_hours'].apply(lambda x: max(0.01, x)).fillna(0.01) # Mínimo 0.01h para evitar división por cero.

        # Total de entregas en el trip (solo dentro de este chunk)
        deliveries_per_trip = fact_df_chunk.groupby('trip_id').size()
        fact_df_chunk['deliveries_in_trip'] = fact_df_chunk['trip_id'].map(deliveries_per_trip).fillna(1).astype('Int64')

        # DELIVERIES_PER_HOUR
        fact_df_chunk['deliveries_per_hour'] = (
            fact_df_chunk['deliveries_in_trip'] / fact_df_chunk['trip_duration_hours']
        ).round(2).fillna(0.0)

        # FUEL_EFFICIENCY_KM_PER_LITER
        # Manejo de división por cero
        fact_df_chunk['fuel_efficiency_km_per_liter'] = np.where(
            fact_df_chunk['fuel_consumed_liters'] > 0,
            (fact_df_chunk['distance_km'] / fact_df_chunk['fuel_consumed_liters']).round(2),
            0.00
        )
        
        # COST_PER_DELIVERY (usando el 'toll_cost' traído del lookup)
        # Costo total del viaje = (Combustible * 5000) + Peajes
        # Costo por entrega = Costo total / Entregas en el viaje
        fact_df_chunk['cost_per_delivery'] = np.where(
            fact_df_chunk['deliveries_in_trip'] != 0,
            ((fact_df_chunk['fuel_consumed_liters'] * 5000 + fact_df_chunk['toll_cost']) / fact_df_chunk['deliveries_in_trip']).round(2),
            0.00
        )
        
        # IS_DAMAGED
        # Lógica: Si hay firma (TRUE), asumimos NO dañado (FALSE). Si no hay firma (FALSE/NULL), es desconocido (NULL).
        fact_df_chunk['is_damaged'] = np.where(
            fact_df_chunk['recipient_signature'] == True,
            False,
            None # False y cualquier otro valor (NULL) se mapean a NULL
        )
        # Fin de CÁLCULOS DE CAMPOS FALTANTES
        
        # 5. Alineación de nombres de columna a MAYÚSCULAS
        fact_df_chunk.rename(columns={
            'delivery_id': 'DELIVERY_ID', 'delivery_status': 'DELIVERY_STATUS', 'package_weight_kg': 'PACKAGE_WEIGHT_KG', 
            'tracking_number': 'TRACKING_NUMBER', 'trip_id': 'TRIP_ID', 'fuel_consumed_liters': 'FUEL_CONSUMED_LITERS', 
            'recipient_signature': 'HAS_SIGNATURE', 'distance_km': 'DISTANCE_KM', # distancia y fuel consumido se usan en cálculos
            'date_key': 'DATE_KEY', 'scheduled_time_key': 'SCHEDULED_TIME_KEY', 'delivered_time_key': 'DELIVERED_TIME_KEY',
            'delivery_time_minutes': 'DELIVERY_TIME_MINUTES', 'delay_minutes': 'DELAY_MINUTES', 'is_on_time': 'IS_ON_TIME', 
            'revenue_per_delivery': 'REVENUE_PER_DELIVERY', 'vehicle_key': 'VEHICLE_KEY', 
            'driver_key': 'DRIVER_KEY', 'route_key': 'ROUTE_KEY', 'customer_key': 'CUSTOMER_KEY',
            # Nuevos campos
            'deliveries_per_hour': 'DELIVERIES_PER_HOUR', 'fuel_efficiency_km_per_liter': 'FUEL_EFFICIENCY_KM_PER_LITER',
            'is_damaged': 'IS_DAMAGED', 'cost_per_delivery': 'COST_PER_DELIVERY'
        }, inplace=True)


        # 6. Carga (modo append) - Asegurar que el orden final sea correcto
        fact_deliveries_final = fact_df_chunk.assign(
            DELIVERY_KEY=fact_df_chunk['DELIVERY_ID'], 
            ETL_BATCH_ID=1, ETL_TIMESTAMP=datetime.now()
        )[[
            'COST_PER_DELIVERY', 'CUSTOMER_KEY', 'DATE_KEY', 'DELAY_MINUTES', 'DELIVERED_TIME_KEY', 
            'DELIVERIES_PER_HOUR', 'DELIVERY_ID', 'DELIVERY_KEY', 'DELIVERY_STATUS', 'DELIVERY_TIME_MINUTES', 
            'DISTANCE_KM', 'DRIVER_KEY', 'ETL_BATCH_ID', 'ETL_TIMESTAMP', 'FUEL_CONSUMED_LITERS', 
            'FUEL_EFFICIENCY_KM_PER_LITER', 'HAS_SIGNATURE', 'IS_DAMAGED', 'IS_ON_TIME', 
            'PACKAGE_WEIGHT_KG', 'REVENUE_PER_DELIVERY', 'ROUTE_KEY', 'SCHEDULED_TIME_KEY', 
            'TRACKING_NUMBER', 'TRIP_ID', 'VEHICLE_KEY'
        ]] 
        
        load_to_snowflake(fact_deliveries_final, 'fact_deliveries', sf_conn, mode='append')
        
    logging.info("ETL de fact_deliveries por chunking completado.")


# --- 4. FUNCIÓN PRINCIPAL DE EJECUCIÓN (SIN CAMBIOS) ---

def run_etl():
    """Orquesta el proceso ETL completo."""
    pg_conn = get_postgres_connection()
    if pg_conn is None:
        return

    # 1. Conexión a Snowflake
    try:
        sf_conn = snowflake.connector.connect(**SNOWFLAKE_CONFIG)
        logging.info("Conexión a Snowflake exitosa.")
    except Exception as e:
        logging.error(f"Error de conexión a Snowflake: {e}")
        return

    # 2. ETL de Dimensiones (Carga Completa)
    # Nota: dim_route_map ahora contiene 'toll_cost'
    dim_vehicle_map = etl_dim_vehicle(pg_conn, sf_conn)
    dim_driver_map = etl_dim_driver(pg_conn, sf_conn)
    dim_route_map = etl_dim_route(pg_conn, sf_conn)
    dim_customer_map = etl_dim_customer(pg_conn, sf_conn)
    
    etl_dim_date(pg_conn, sf_conn)
    etl_dim_time(pg_conn, sf_conn)

    # 3. ETL de la Tabla de Hechos (Carga por Chunks)
    etl_fact_deliveries(pg_conn, sf_conn, dim_vehicle_map, dim_driver_map, dim_route_map, dim_customer_map)

    # 4. Cerrar conexiones
    pg_conn.close()
    sf_conn.close()
    logging.info("Proceso ETL finalizado.")

if __name__ == '__main__':
    run_etl()