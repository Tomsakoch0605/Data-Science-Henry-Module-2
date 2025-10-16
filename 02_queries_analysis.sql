--BASICAS--

-- Query 1: Contar vehiculos por tipo
-- Problema de negocio: Conocer la composición de la flota
select distinct 
v.vehicle_type,
count(v.license_plate) as vehicles
from vehicles v
group by v.vehicle_type
order by vehicles desc;

-- Query 2:  Licencias proximas a vencer
-- Problema de negocio: Evitar porblemas legales por licencias vencidas
--
select
concat(d.first_name,' ' ,d.last_name) as driver_name,
d.license_expiry
from drivers d 
where extract(year from d.license_expiry) in ('2026')
order by d.license_expiry ASC;


--- Query 3: Total de viajes por estado
-- Problema de negocio: Monitorear operaciones en curso

select
count(t.trip_id) as viajes,
r.destination_city,
r.origin_city 
from trips t 
left join routes r on t.route_id = r.route_id
group by r.destination_city, r.origin_city
order by viajes desc;

--INTERMEDIAS--

-- Query 4: Total de entregas por ciudad destino en los últimos 2 meses
-- Problema de negocio: Identificar demanda por ciudad para planificación de recursos

select
r.destination_city,
count(d.delivery_id) as total_deliveries,
count(distinct t.trip_id ) as total_trips,
SUM(d.package_weight_kg) as total_weight_kg
from routes r 
left join trips t on r.route_id = t.route_id
left join deliveries d on t.trip_id = d.trip_id
where t.departure_datetime >= '2025-07-01' and  t.departure_datetime <='2025-09-30'
group by (r.destination_city)
order by total_deliveries desc, total_trips desc, total_weight_kg desc;

-- Query 5: Conductores activos con cantidad de viajes completados
-- Problema de negocio: Evaluar carga de trabajo por conductor

select
concat(d.first_name, ' ', d.last_name) as driver_name,
count(t.trip_id) as trips_count,
sum(case
	when t.status = 'completed' then 1
	else 0
end) as completed_trips
from drivers d 
left join trips t on d.driver_id = t.driver_id
where d.status = 'active'
group by concat(d.first_name, ' ', d.last_name)
order by completed_trips desc;

-- Query 6: Promedio de entregas por conductor en los últimos 6 meses
-- Problema de negocio: Medir productividad individual de conductores

select distinct 
	concat(d2.first_name, d2.last_name) as drivers,
	round(avg(d.delivery_id),1) as complete_deliveries
from deliveries d
left join trips t on d.trip_id = t.trip_id
left join drivers d2 on t.driver_id = d2.driver_id 
where d.delivery_status = 'delivered' and d.delivered_datetime >= '2024-06-01' and d.delivered_datetime >= '2024-12-31'
group by concat(d2.first_name, d2.last_name)
order by complete_deliveries desc;

-- Query 7: Rutas con mayor consumo de combustible por kilómetro
-- Problema de negocio: Identificar rutas ineficientes para optimización

select distinct 
	r.route_code,
	round(sum(t.fuel_consumed_liters),2) as total_fuel_consumed,
	round(SUM(r.distance_km),2) as total_km
from routes r 
left join trips t on t.route_id = r.route_id
group by r.route_id, r.route_code
order by total_fuel_consumed, total_km desc;

--AVANZADAS--

-- Query 8: Análisis de entregas retrasadas por día de la semana
-- Problema de negocio: Identificar patrones de retraso para mejorar planificación

WITH delays AS (
    SELECT
        d2.driver_id,
        d2.first_name,
        d2.last_name,
        SUM(d.delivered_datetime - d.scheduled_datetime) AS total_delay
    FROM deliveries d
    LEFT JOIN trips t ON d.trip_id = t.trip_id
    LEFT JOIN drivers d2 ON t.driver_id = d2.driver_id
    GROUP BY d2.driver_id, d2.first_name, d2.last_name 
)
SELECT
    driver_id,
    CONCAT(first_name, ' ', last_name) AS driver_name,
    total_delay
FROM delays
WHERE total_delay IS NOT NULL AND total_delay > '1 hour'::interval
ORDER BY total_delay DESC;

-- Query 9: Costo de mantenimiento por Km recorrido
-- Problema de negocio: Evaluar costo-beneficio de cada tipo de vehiculo

with metricas_vehiculos as(
	select 	v.vehicle_id,
			v.license_plate, 
			v.vehicle_type,
			count(distinct t.trip_id) as CantidadViajes,
			sum(r.distance_km) as KilometrosRecorridos,
			sum(m."cost") as CostoMantenimiento,
			count(distinct m.maintenance_id) as CantidadMantenimiento
	from vehicles as v
	left join trips as t on v.vehicle_id = t.vehicle_id 
	left join routes as r on t.route_id = r.route_id 
	left join maintenance as m on v.vehicle_id  = m.vehicle_id 
	where t.status = 'completed' 
	group by v.vehicle_id, v.license_plate, v.vehicle_type)
select  
		vehicle_type,
		count(vehicle_id) as CantidadVehiculos,
		sum(CantidadViajes) as CantidadViajes,
		sum(KilometrosRecorridos) as KmRecorridos,
		sum(CostoMantenimiento) as CostoMantenimiento,
		sum(CantidadMantenimiento) as CantidadMantenimiento,
		round(sum(CostoMantenimiento)/sum(KilometrosRecorridos),2) as costo_km,
		round(avg(CostoMantenimiento)/sum(CantidadMantenimiento),2) as costo_prom_mantenimiento 
from metricas_vehiculos
group by vehicle_type;

-- Query 10: Ranking dinámico de eficiencia de conductores con análisis de tendencia
-- Problema de negocio: Identificar conductores más eficientes y su evolución en el tiempo

WITH monthly_efficiency AS (
    SELECT 
        d.driver_id,
        CONCAT(d.first_name, ' ', d.last_name) AS driver_name,
        DATE_TRUNC('month', t.departure_datetime) AS month_year,
        COUNT(DISTINCT t.trip_id) AS trips_completed,
        COUNT(del.delivery_id) AS deliveries_made,
        SUM(del.package_weight_kg) AS total_weight,
        SUM(r.distance_km) AS total_distance,
        SUM(t.fuel_consumed_liters) AS total_fuel,
        AVG(EXTRACT(EPOCH FROM (t.arrival_datetime - t.departure_datetime))/3600) AS avg_trip_hours
    FROM drivers d
    INNER JOIN trips t ON d.driver_id = t.driver_id
    INNER JOIN routes r ON t.route_id = r.route_id
    LEFT JOIN deliveries del ON t.trip_id = del.trip_id AND del.delivery_status = 'delivered'
    WHERE t.status = 'completed'
        AND t.departure_datetime >= CURRENT_DATE - INTERVAL '6 months'
    GROUP BY d.driver_id, driver_name, DATE_TRUNC('month', t.departure_datetime)
),
efficiency_metrics AS (
    SELECT 
        *,
        CASE 
            WHEN total_distance > 0 THEN total_fuel / total_distance 
            ELSE 0 
        END AS fuel_efficiency,
        CASE 
            WHEN total_distance > 0 THEN total_weight / total_distance 
            ELSE 0 
        END AS weight_efficiency,
        CASE 
            WHEN trips_completed > 0 THEN deliveries_made / trips_completed::decimal 
            ELSE 0 
        END AS delivery_success_rate
    FROM monthly_efficiency
),
ranked_drivers AS (
    SELECT 
        *,
        -- Ranking mensual por eficiencia combinada
        RANK() OVER (
            PARTITION BY month_year 
            ORDER BY (fuel_efficiency * 0.4 + weight_efficiency * 0.3 + delivery_success_rate * 0.3) DESC
        ) AS monthly_rank,
        -- Comparación con mes anterior
        LAG(fuel_efficiency) OVER (PARTITION BY driver_id ORDER BY month_year) AS prev_fuel_eff,
        LAG(delivery_success_rate) OVER (PARTITION BY driver_id ORDER BY month_year) AS prev_delivery_rate,
        -- Tendencia de 3 meses
        AVG(fuel_efficiency) OVER (
            PARTITION BY driver_id 
            ORDER BY month_year 
            ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
        ) AS fuel_3mo_avg
    FROM efficiency_metrics
)
SELECT 
    driver_name,
    TO_CHAR(month_year, 'YYYY-MM') AS periodo,
    trips_completed,
    deliveries_made,
    ROUND(fuel_efficiency, 2) AS litros_por_km,
    ROUND(delivery_success_rate * 100, 1) AS porcentaje_entregas,
    monthly_rank AS ranking_mensual,
    ROUND(
        ((fuel_efficiency - COALESCE(prev_fuel_eff, fuel_efficiency)) / 
        NULLIF(COALESCE(prev_fuel_eff, fuel_efficiency), 0)) * 100, 1
    ) AS cambio_eficiencia_combustible,
    ROUND(fuel_3mo_avg, 2) AS promedio_3_meses
FROM ranked_drivers
WHERE monthly_rank <= 10
ORDER BY month_year DESC, monthly_rank ASC;

-- Query 11: Análisis predictivo de mantenimiento y correlación con fallas
-- Problema de negocio: Predecir necesidades de mantenimiento y costos futuros

WITH maintenance_intervals AS (
    SELECT 
        v.vehicle_id,
        v.license_plate,
        v.vehicle_type,
        m.maintenance_type,
        m.maintenance_date,
        m.cost,
        LEAD(m.maintenance_date) OVER (
            PARTITION BY v.vehicle_id 
            ORDER BY m.maintenance_date
        ) AS next_maintenance_date,
        LEAD(m.maintenance_type) OVER (
            PARTITION BY v.vehicle_id 
            ORDER BY m.maintenance_date
        ) AS next_maintenance_type,
        (LEAD(m.maintenance_date) OVER (
            PARTITION BY v.vehicle_id 
            ORDER BY m.maintenance_date
        ) - m.maintenance_date) AS days_until_next
    FROM vehicles v
    INNER JOIN maintenance m ON v.vehicle_id = m.vehicle_id
),
vehicle_usage AS (
    SELECT 
        v.vehicle_id,
        COUNT(t.trip_id) AS total_trips,
        SUM(r.distance_km) AS total_km,
        SUM(t.fuel_consumed_liters) AS total_fuel,
        MAX(t.departure_datetime) AS last_trip_date,
        AVG(EXTRACT(EPOCH FROM (t.arrival_datetime - t.departure_datetime))/3600) AS avg_trip_hours
    FROM vehicles v
    LEFT JOIN trips t ON v.vehicle_id = t.vehicle_id
    LEFT JOIN routes r ON t.route_id = r.route_id
    WHERE t.status = 'completed'
    GROUP BY v.vehicle_id
),
failure_analysis AS (
    SELECT 
        t.vehicle_id,
        COUNT(*) AS total_failures,
        AVG(EXTRACT(EPOCH FROM (t.arrival_datetime - t.departure_datetime))/3600) AS avg_failure_trip_hours
    FROM trips t
    WHERE EXISTS (
        SELECT 1 FROM deliveries d 
        WHERE d.trip_id = t.trip_id 
        AND d.delivery_status IN ('failed', 'returned')
    )
    GROUP BY t.vehicle_id
),
maintenance_patterns AS (
    SELECT 
        mi.*,
        vu.total_trips,
        vu.total_km,
        vu.total_fuel,
        COALESCE(fa.total_failures, 0) AS total_failures,
        CASE 
            WHEN vu.total_km > 0 THEN mi.cost / vu.total_km 
            ELSE 0 
        END AS cost_per_km,
        
        AVG(mi.days_until_next) OVER (PARTITION BY mi.vehicle_type, mi.maintenance_type) AS avg_interval_days,
        
        CASE 
            WHEN mi.days_until_next < (COALESCE(AVG(mi.days_until_next) OVER (PARTITION BY mi.vehicle_type, mi.maintenance_type), 30) * 0.7)
            THEN 'URGENT'
            ELSE 'SCHEDULED'
        END AS maintenance_priority
    FROM maintenance_intervals mi
    LEFT JOIN vehicle_usage vu ON mi.vehicle_id = vu.vehicle_id
    LEFT JOIN failure_analysis fa ON mi.vehicle_id = fa.vehicle_id
    WHERE mi.next_maintenance_date IS NOT NULL
)
SELECT 
    mp.vehicle_type,
    mp.maintenance_type,
    COUNT(*) AS total_maintenances,
    ROUND(AVG(mp.cost), 2) AS avg_cost,
    ROUND(AVG(mp.days_until_next), 1) AS avg_interval_days,
    ROUND(AVG(mp.cost_per_km), 4) AS avg_cost_per_km,
    SUM(mp.total_failures) AS total_failures,
    ROUND(
        CORR(mp.days_until_next, mp.total_failures)::numeric, 
    2) AS failure_correlation,
    
    ROUND(
        AVG(mp.cost) * (1 + (COALESCE(AVG(mp.total_km), 0) / 10000) * 0.1), 
    2) AS predicted_next_cost,
    
    ROUND(
        100.0 * SUM(CASE WHEN mp.maintenance_priority = 'URGENT' THEN 1 ELSE 0 END) / COUNT(*), 
    1) AS urgent_maintenance_percent
FROM maintenance_patterns mp
GROUP BY mp.vehicle_type, mp.maintenance_type
ORDER BY mp.vehicle_type, avg_cost DESC;

-- Query 12: Análisis multidimensional de rendimiento de rutas con operaciones PIVOT
-- Problema de negocio: Evaluación completa de rutas por múltiples dimensiones

WITH route_base_metrics AS (
    SELECT 
        r.route_id,
        r.route_code,
        r.origin_city,
        r.destination_city,
        r.distance_km,
        DATE_TRUNC('month', t.departure_datetime) AS month_year,
        -- Métricas básicas
        COUNT(t.trip_id) AS total_trips,
        SUM(CASE WHEN t.status = 'completed' THEN 1 ELSE 0 END) AS completed_trips,
        SUM(t.fuel_consumed_liters) AS total_fuel,
        COUNT(d.delivery_id) AS total_deliveries,
        SUM(CASE WHEN d.delivery_status = 'delivered' THEN 1 ELSE 0 END) AS successful_deliveries,
        SUM(d.package_weight_kg) AS total_weight,
        AVG(EXTRACT(EPOCH FROM (t.arrival_datetime - t.departure_datetime))/3600) AS avg_trip_hours,
        -- Métricas de eficiencia
        CASE 
            WHEN SUM(r.distance_km) > 0 THEN SUM(t.fuel_consumed_liters) / SUM(r.distance_km)
            ELSE 0 
        END AS fuel_efficiency
    FROM routes r
    LEFT JOIN trips t ON r.route_id = t.route_id
    LEFT JOIN deliveries d ON t.trip_id = d.trip_id
    WHERE t.departure_datetime >= CURRENT_DATE - INTERVAL '12 months'
    GROUP BY r.route_id, r.route_code, r.origin_city, r.destination_city, r.distance_km, 
             DATE_TRUNC('month', t.departure_datetime)
),
route_rankings AS (
    SELECT 
        *,
        
        RANK() OVER (
            PARTITION BY month_year 
            ORDER BY fuel_efficiency ASC
        ) AS fuel_efficiency_rank,
        
        RANK() OVER (
            PARTITION BY month_year 
            ORDER BY (successful_deliveries::decimal / NULLIF(total_deliveries, 0)) DESC
        ) AS delivery_success_rank,
        
        RANK() OVER (
            PARTITION BY month_year 
            ORDER BY avg_trip_hours ASC
        ) AS speed_rank,
        
        LAG(total_trips) OVER (
            PARTITION BY route_id 
            ORDER BY month_year
        ) AS prev_month_trips,
        
        AVG(total_trips) OVER (
            PARTITION BY route_id 
            ORDER BY month_year 
            ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
        ) AS trips_3mo_avg
    FROM route_base_metrics
),
consolidated_scores AS (
    SELECT 
        route_id,
        route_code,
        origin_city,
        destination_city,
        month_year,
        total_trips,
        completed_trips,
        ROUND(fuel_efficiency, 3) AS fuel_efficiency,
        ROUND(
            (successful_deliveries::decimal / NULLIF(total_deliveries, 0)) * 100, 1
        ) AS delivery_success_rate,
        ROUND(avg_trip_hours, 1) AS avg_trip_hours,
        
        (fuel_efficiency_rank + delivery_success_rank + speed_rank) AS composite_score,
        
        CASE 
            WHEN prev_month_trips > 0 
            THEN ROUND(((total_trips - prev_month_trips) / prev_month_trips::decimal) * 100, 1)
            ELSE NULL 
        END AS growth_percentage,
        trips_3mo_avg
    FROM route_rankings
)

SELECT 
    destination_city AS ciudad_destino,
    COUNT(*) AS total_rutas,
    ROUND(AVG(fuel_efficiency), 3) AS eficiencia_combustible_promedio,
    ROUND(AVG(delivery_success_rate), 1) AS tasa_exito_entregas,
    ROUND(AVG(avg_trip_hours), 1) AS horas_viaje_promedio,
   
    ROUND(AVG(CASE WHEN EXTRACT(quarter FROM month_year) = 1 THEN composite_score END), 1) AS score_t1,
    ROUND(AVG(CASE WHEN EXTRACT(quarter FROM month_year) = 2 THEN composite_score END), 1) AS score_t2,
    ROUND(AVG(CASE WHEN EXTRACT(quarter FROM month_year) = 3 THEN composite_score END), 1) AS score_t3,
    ROUND(AVG(CASE WHEN EXTRACT(quarter FROM month_year) = 4 THEN composite_score END), 1) AS score_t4,
   
    ROUND(AVG(growth_percentage), 1) AS crecimiento_promedio,
    
    CASE 
        WHEN AVG(composite_score) <= 10 THEN 'EXCELENTE'
        WHEN AVG(composite_score) <= 20 THEN 'BUENO'
        WHEN AVG(composite_score) <= 30 THEN 'REGULAR'
        ELSE 'MEJORABLE'
    END AS clasificacion_global
FROM consolidated_scores
GROUP BY destination_city
HAVING COUNT(*) >= 5  
ORDER BY AVG(composite_score) ASC;