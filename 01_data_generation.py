from calendar import month
import random
import logging
from turtle import distance
from faker import Faker
import pandas as pd
import numpy as np
from datetime import datetime, timedelta, date
from dateutil.relativedelta import relativedelta
from io import StringIO
import psycopg2
from psycopg2.extras import execute_values
import os
from dotenv import load_dotenv

# Cargar variables de entorno
load_dotenv() 

# ---------- CONFIG ----------
DB_CONFIG = {
    "host": os.environ.get("POSTGRES_HOST", "localhost"),
    "port": os.environ.get("POSTGRES_PORT", 5432),
    "dbname": os.environ.get("POSTGRES_DBNAME"),
    "user": os.environ.get("POSTGRES_USER", "postgres"),
    "password": os.environ.get("POSTGRES_PASSWORD")
}

BATCH_TRIPS = 10000
BATCH_DEL = 50000
Faker.seed(42)
fake = Faker("es_MX")
random.seed(42)
np.random.seed(42)

VEHICLE_TYPES = ["Camión Grande", "Camión Mediano", "Van", "Motocicleta"]
MAINT_TYPES = ["Cambio de aceite", "Revisión de frenos", "Cambio de llantas","Mantenimiento general", "Revisión de motor", "Alineación y balanceo"]
CITIES = {"Ciudad de México": "CDMX","Guadalajara": "GDL","Monterrey": "MTY","Puebla": "PUE","Querétaro": "QRO"}

# Datos para rutas (Origen, Destino, Distancia, Peaje, Tiempo)
ROUTE_FIXED_DATA = [
    ("CDMX", "GDL", 540, 400, 6.5),
    ("CDMX", "MTY", 900, 600, 9.0),
    ("CDMX", "PUE", 130, 100, 2.0),
    ("CDMX", "QRO", 210, 200, 2.5),
    ("GDL", "PUE", 640, 300, 8.0),
    ("GDL", "MTY", 770, 500, 8.5),
    ("GDL", "QRO", 370, 250, 4.5),
    ("QRO", "PUE", 180, 150, 2.5),
    ("QRO", "MTY", 700, 400, 7.5),
    ("MTY", "PUE", 1000, 700, 11.0)
]

logging.basicConfig(level=logging.INFO, filename='data_gen.log', filemode='w',
                    format='%(asctime)s %(levelname)s %(message)s')
logger = logging.getLogger()

# ---------- DB helpers ----------
def get_conn():
    return psycopg2.connect(**DB_CONFIG)

def copy_df_to_table(conn, df, table_name, columns):
    buffer = StringIO()
    df.to_csv(buffer, index=False, header=False)
    buffer.seek(0)
    cur = conn.cursor()
    sql = f"COPY {table_name} ({','.join(columns)}) FROM STDIN WITH (FORMAT csv)"
    cur.copy_expert(sql, buffer)
    cur.close()
    conn.commit()

def insert_many(conn, table, df, columns):
    cur = conn.cursor()
    values = [tuple(x) for x in df[columns].to_numpy()]
    cols = ",".join(columns)
    sql = f"INSERT INTO {table} ({cols}) VALUES %s"
    execute_values(cur, sql, values, page_size=1000)
    conn.commit()
    cur.close()

# ---------- Generators ----------
def random_plate():
    letters = ''.join(random.choices('ABCDEFGHIJKLMNOPQRSTUVWXYZ', k=3))
    nums = ''.join(random.choices('0123456789', k=4))
    return f"{letters}-{nums}"

def gen_vehicles(n=200):
    rows=[]
    today = datetime.now()
    min_date = today - timedelta(days=365*5)
    for _ in range(n):
        t = random.choice(VEHICLE_TYPES)
        cap = {"Camión Grande":20000,"Camión Mediano":10000,"Van":1500,"Motocicleta":100}[t]
        sv = random.choices(['active','inactive'], weights=[0.93,0.07])[0]
        fuel = {"Camión Grande":'Diesel',"Camión Mediano":'Diesel',"Van":'Electrico',"Motocicleta":'Gasolina'}[t]
        
        acquisition_date = min_date + timedelta(days=random.randint(0, (today - min_date).days))
        
        rows.append({
            "license_plate": random_plate(),
            "vehicle_type": t,
            "capacity_kg": cap,
            'fuel_type': fuel,
            "acquisition_date": acquisition_date,
            "status": sv
        })
    return pd.DataFrame(rows)

def gen_drivers(n=400):
    rows=[]
    today = date.today()
    for _ in range(n):
        expiry = today + timedelta(days=random.randint(365,5*365))
        hired = today - timedelta(days=random.randint(30,5*365))
        sd = random.choices(['active','inactive'], weights=[0.93,0.07])[0]
        rows.append({
            "employee_code": fake.bothify(text='??-####'),
            "first_name": fake.first_name(),
            "last_name": fake.last_name(),
            "license_number": fake.bothify(text='??-########'),
            "license_expiry": expiry,
            "hire_date": hired,
            "phone": fake.phone_number(),
            "status": sd
        })
    return pd.DataFrame(rows)

def gen_routes(cities=CITIES, fixed_data=ROUTE_FIXED_DATA):
    rows=[]
    for i, (orig_code, dest_code, distance_km, toll_cost, estimated_duration_hours) in enumerate(fixed_data):
        
        origin = [k for k, v in cities.items() if v == orig_code][0]
        destination = [k for k, v in cities.items() if v == dest_code][0]
        
        # Pequeña variación para simular diferentes rutas dentro de ese par Origen/Destino
        var_dist = distance_km * random.uniform(0.98, 1.02)
        var_dur = estimated_duration_hours * random.uniform(0.98, 1.02)
        var_toll = toll_cost * random.uniform(0.98, 1.02)

        route_code = f"{orig_code}-{dest_code}"
        
        rows.append({
            "route_code": route_code,
            "origin_city": origin,
            "destination_city": destination,
            "estimated_duration_hours": round(var_dur, 2), 
            "distance_km": round(var_dist, 2),
            "toll_cost": round(var_toll, 2)
        })
        
    existing_pairs = {(r['origin_city'], r['destination_city']) for r in rows}
    
    # Crear rutas inversas
    inverse_rows = []
    for r in rows:
        origin = r['origin_city']
        dest = r['destination_city']
        
        if (dest, origin) not in existing_pairs:
            orig_code = cities[dest]
            dest_code = cities[origin]
            route_code = f"{orig_code}-{dest_code}"
            
            inverse_rows.append({
                "route_code": route_code,
                "origin_city": dest,
                "destination_city": origin,
                "estimated_duration_hours": r['estimated_duration_hours'] * random.uniform(0.95, 1.05),
                "distance_km": r['distance_km'] * random.uniform(0.95, 1.05),
                "toll_cost": r['toll_cost'] * random.uniform(0.95, 1.05)
            })
            
    rows.extend(inverse_rows)
    return pd.DataFrame(rows)

def gethourly_distribution():
    base = np.ones(24)*0.5
    peaks = [8,9,10,15,16]
    for p in peaks:
        base[p]+=3
    for h in range(0,6):
        base[h]*=0.3
    return base/base.sum()

HOURLY_DIST = gethourly_distribution()

def sample_departure(start_date, end_date):
    total_days = (end_date - start_date).days
    day_offset = random.randint(0, max(0, total_days))
    chosen_day = start_date + timedelta(days=day_offset)
    hour = np.random.choice(np.arange(24), p=HOURLY_DIST)
    minute = random.randint(0,59)
    second = random.randint(0,59)
    return datetime(chosen_day.year, chosen_day.month, chosen_day.day, hour, minute, second)

def estimate_duration_hours(base_hours, n_deliveries):
    """
    Estima la duración real añadiendo un factor por el número de entregas.
    Asume 10 minutos adicionales por cada entrega.
    """
    extra_time_seconds = n_deliveries * 10 * 60 # 10 minutes per delivery
    total_seconds = (base_hours * 3600) + extra_time_seconds
    
    total_seconds *= random.uniform(0.98, 1.08)
    
    return timedelta(seconds=int(total_seconds))

# --- Corrección 2: Función de consumo de combustible
def calculate_fuel_consumption(distance_km, vehicle_type, total_weight_kg):
    
    base_efficiency = {
        "Camión Grande": random.uniform(0.20, 0.30),
        "Camión Mediano": random.uniform(0.15, 0.25),
        "Van": random.uniform(0.05, 0.10),
        "Motocicleta": random.uniform(0.03, 0.05)
    }
    
    efficiency = base_efficiency[vehicle_type]
    
    weight_factor = 1.0
    if vehicle_type in ["Camión Grande", "Camión Mediano"]:
        max_cap = {"Camión Grande": 20000, "Camión Mediano": 10000}[vehicle_type]
        weight_factor = 1.0 + (total_weight_kg / max_cap) * random.uniform(0.1, 0.2)
        
    consumption = distance_km * efficiency * weight_factor
    return round(consumption, 2)


# ---------- Main flow ----------
def main():
    logger.info("Inicio generación de datos")
    conn = get_conn()

    # create audit row
    cur = conn.cursor()
    cur.execute("INSERT INTO load_audit (load_name, table_name, rows_started, started_at, status) VALUES (%s,%s,%s,%s,%s) RETURNING load_id",
                ("full_data_gen","all",0,datetime.now(),"running"))
    load_id = cur.fetchone()[0]
    conn.commit()
    cur.close()

    try:
        vehicles_df = gen_vehicles(200)
        drivers_df = gen_drivers(400)
        routes_df = gen_routes() 
        vehicle_map = vehicles_df.reset_index().reset_index().set_index('index').to_dict('index')
        vehicle_type_map = {idx + 1: row['vehicle_type'] for idx, row in vehicles_df.iterrows()}


        logger.info("Insertando tablas maestras...")
        insert_many(conn, "vehicles", vehicles_df, ["license_plate","vehicle_type","capacity_kg", "fuel_type", "acquisition_date","status"])
        insert_many(conn, "drivers", drivers_df, ["employee_code","first_name","last_name","license_number","license_expiry","hire_date","phone","status"])
        insert_many(conn, "routes", routes_df, ["route_code","origin_city","destination_city","estimated_duration_hours","toll_cost","distance_km"])
        logger.info("Maestras insertadas")

        # Trips generation
        n_trips = 100_000
        start_date = datetime.now() - timedelta(days=365*2)
        end_date = datetime.now()
        logger.info("Generando trips y copiando por batches")
        cols_trips = ["vehicle_id","driver_id","route_id","departure_datetime","arrival_datetime","status","fuel_consumed_liters","total_weight_kg"]
        num_vehicles = vehicles_df.shape[0]
        num_drivers = drivers_df.shape[0]
        num_routes = routes_df.shape[0]

        route_data_list = routes_df.to_dict('records')

        trip_counter = 0
        while trip_counter < n_trips:
            this_batch = min(BATCH_TRIPS, n_trips - trip_counter)
            rows=[]
            for i in range(this_batch):
                vid = random.randint(1,num_vehicles)
                did = random.randint(1,num_drivers)
                rid = random.randint(1,num_routes)
                
                route_data = route_data_list[rid - 1] 
                
                route_distance = route_data['distance_km']
                base_duration = route_data['estimated_duration_hours']

                n_del = random.choices([2,3,4,5,6], weights=[5,10,50,20,15])[0] 
                
                simulated_weight = round(random.uniform(0.5, 50.0) * n_del, 2)
                
                dep = sample_departure(start_date,end_date)
                
                dur = estimate_duration_hours(base_duration, n_del) 
                arr = dep + dur
                status = random.choices(['completed','cancelled','in_progress'], weights=[0.9,0.07,0.03])[0]
                
                vtype = vehicle_type_map[vid]
                fuel_consumed = calculate_fuel_consumption(route_distance, vtype, simulated_weight)
                
                rows.append({
                    "vehicle_id": vid,
                    "driver_id": did,
                    "route_id": rid,
                    "departure_datetime": dep,
                    "arrival_datetime": arr,
                    "status": status,
                    "fuel_consumed_liters": fuel_consumed,
                    "total_weight_kg": 0  
                })
            trips_df = pd.DataFrame(rows)[cols_trips]
            copy_df_to_table(conn, trips_df, "trips", cols_trips)
            trip_counter += this_batch
            logger.info(f"Trips insertados: {trip_counter}/{n_trips}")

        trips_db = pd.read_sql("SELECT trip_id, departure_datetime, arrival_datetime, route_id FROM trips ORDER BY trip_id", conn)
        logger.info("Generando deliveries para cada trip (esto puede tardar)")
        del_rows = []
        
        for idx, r in trips_db.iterrows():
            dep = r['departure_datetime']
            arr = r['arrival_datetime']
            n = random.choices([2,3,4,5,6], weights=[5,10,50,20,15])[0]
            total_seconds = max(1,(arr - dep).total_seconds())
            
            for i in range(1,n+1):
                frac = (i-0.5)/n
                expected = dep + timedelta(seconds=int(frac*total_seconds))
                
                if random.random() < 0.95:
                    actual = expected + timedelta(seconds=random.randint(-1800,1800))
                    status = 'delivered'
                else:
                    actual = None
                    status = random.choice(['failed','returned'])
                    
                del_rows.append({
                    "trip_id": int(r['trip_id']),
                    "tracking_number": fake.unique.bothify(text='?-####'),
                    "customer_name": fake.name(),
                    "delivery_address": fake.address().replace("\n", ", "),
                    "package_weight_kg": round(random.uniform(0.5,50.0),2),
                    "scheduled_datetime": expected,
                    "delivered_datetime": actual,
                    "delivery_status": status,
                    "recipient_signature": status == 'delivered'
                })
            if len(del_rows) >= BATCH_DEL:
                del_df = pd.DataFrame(del_rows)
                copy_df_to_table(conn, del_df, "deliveries", ["trip_id","tracking_number","customer_name","delivery_address","package_weight_kg","scheduled_datetime","delivered_datetime","delivery_status","recipient_signature"])
                logger.info(f"Insertadas {len(del_rows)} deliveries (batch)")
                del_rows = []
        if del_rows:
            del_df = pd.DataFrame(del_rows)
            copy_df_to_table(conn, del_df, "deliveries", ["trip_id","tracking_number","customer_name","delivery_address","package_weight_kg","scheduled_datetime","delivered_datetime","delivery_status","recipient_signature"])
            logger.info(f"Insertadas últimas {len(del_rows)} deliveries")
            
        logger.info("Calculando total_weight_kg para cada trip")
        cur = conn.cursor()
        
        update_weight_query = """
        UPDATE trips 
        SET total_weight_kg = subquery.total_package_weight
        FROM (
            SELECT trip_id, SUM(package_weight_kg) as total_package_weight
            FROM deliveries 
            GROUP BY trip_id
        ) AS subquery
        WHERE trips.trip_id = subquery.trip_id
        """
        
        cur.execute(update_weight_query)
        conn.commit()
        logger.info("total_weight_kg actualizado en trips")
        
        # Maintenance
        logger.info("Generando maintenance")
        
        # Recargar los vehículos después de la inserción para obtener los IDs
        vehicles_with_ids = pd.read_sql("SELECT vehicle_id, acquisition_date, vehicle_type FROM vehicles ORDER BY vehicle_id", conn)
        vehicle_acq_dates = vehicles_with_ids.set_index('vehicle_id')['acquisition_date'].to_dict()

        total_trips = trips_db.shape[0]
        n_maint = max(1, int(total_trips/200))
        technician_names = [fake.name() for _ in range(10)]
        
        maint_rows = []
        for _ in range(n_maint):
            vid = random.randint(1, num_vehicles)
            acq_date = vehicle_acq_dates[vid]
            
            if isinstance(acq_date, date) and not isinstance(acq_date, datetime):
                acq_datetime = datetime(acq_date.year, acq_date.month, acq_date.day)
            else:
                acq_datetime = acq_date
            
            acq_timedelta = (datetime.now() - acq_datetime).total_seconds()
            
            maint_offset_seconds = random.randint(int(acq_timedelta * 0.1), int(acq_timedelta))
            
            maint_date_dt = acq_datetime + timedelta(seconds=maint_offset_seconds)
            
            if maint_date_dt.date() > date.today():
                 maint_date = date.today() - timedelta(days=random.randint(1, 30))
            else:
                maint_date = maint_date_dt.date()

            cost_dict = {"Cambio de aceite":1000, "Revisión de frenos":1500, "Cambio de llantas":6000,"Mantenimiento general":2400, "Revisión de motor":3200, "Alineación y balanceo":4800}
            mt = random.choice(MAINT_TYPES)
            months_to_add = random.randint(6, 12)
            
            maint_rows.append({
                "vehicle_id": vid,
                "maintenance_type": mt,
                "maintenance_date": maint_date,
                "description": fake.sentence(),
                "cost": cost_dict[mt] * random.uniform(0.9, 1.1),
                "next_maintenance_date": maint_date + relativedelta(months=months_to_add),
                "performed_by": random.choice(technician_names)
            })
        maint_df = pd.DataFrame(maint_rows)
        copy_df_to_table(conn, maint_df, "maintenance", ["vehicle_id","maintenance_type","maintenance_date","description","cost","next_maintenance_date","performed_by"])
        logger.info("Maintenance insertado")
        
        cur.close()

        cur = conn.cursor()
        cur.execute("UPDATE load_audit SET rows_inserted = %s, finished_at = %s, status = %s WHERE load_id = %s",
                    (n_trips, datetime.now(), "success", load_id))
        conn.commit()
        cur.close()
        logger.info("Generación completada con éxito")

    except Exception as e:
        logger.exception("Error durante la generación")
        cur = conn.cursor()
        cur.execute("UPDATE load_audit SET finished_at=%s, status=%s, message=%s WHERE load_id=%s",
                    (datetime.now(), "failed", str(e), load_id))
        conn.commit()
        cur.close()
    finally:
        conn.close()

if __name__ == "__main__":
    main()