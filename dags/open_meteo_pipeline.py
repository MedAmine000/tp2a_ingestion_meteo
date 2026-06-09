"""TP 2A - Ingestion API Open-Meteo pour plusieurs villes.

Pipeline : fetch -> transform -> load
- fetch : appel reel a l'API Open-Meteo (pas de cle requise)
- transform : selection des champs utiles, structuration pour la table cible
- load : insertion dans PostgreSQL
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime, timedelta
import requests

# Villes a ingerer (nom, latitude, longitude)
CITIES = [
    ("Paris", 48.8566, 2.3522),
    ("Lyon", 45.7640, 4.8357),
    ("Marseille", 43.2965, 5.3698),
]

OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"
POSTGRES_CONN_ID = "postgres_meteo"


def fetch_weather(**kwargs):
    """Appelle l'API Open-Meteo pour chaque ville et retourne les reponses brutes."""
    results = []

    for city_name, lat, lon in CITIES:
        params = {
            "latitude": lat,
            "longitude": lon,
            "current": "temperature_2m,relative_humidity_2m,wind_speed_10m,weather_code",
        }
        response = requests.get(OPEN_METEO_URL, params=params, timeout=10)
        response.raise_for_status()

        raw = response.json()
        raw["_city_name"] = city_name
        results.append(raw)
        print(f"[fetch] {city_name} : {raw['current']}")

    return results


def transform_weather(**kwargs):
    """Extrait les champs utiles et structure pour la table cible.

    Champs retenus depuis l'API :
    - temperature_2m     -> temperature a 2m du sol (C)
    - relative_humidity_2m -> humidite relative (%)
    - wind_speed_10m     -> vitesse du vent a 10m (km/h)
    - weather_code       -> code WMO (type de temps)
    - time               -> horodatage de la mesure

    Champs ajoutes par le pipeline :
    - ville, latitude, longitude (contexte geographique)
    """
    ti = kwargs["ti"]
    raw_list = ti.xcom_pull(task_ids="fetch_weather")

    if not raw_list:
        raise ValueError("Aucune donnee recue de fetch_weather")

    transformed = []
    for raw in raw_list:
        current = raw.get("current")
        if current is None:
            raise ValueError(f"Reponse API invalide pour {raw.get('_city_name')}")

        record = {
            "ville": raw["_city_name"],
            "latitude": raw["latitude"],
            "longitude": raw["longitude"],
            "temperature_c": current["temperature_2m"],
            "humidite_pct": current["relative_humidity_2m"],
            "vent_kmh": current["wind_speed_10m"],
            "code_meteo": current["weather_code"],
            "date_mesure": current["time"],
        }
        transformed.append(record)
        print(f"[transform] {record['ville']} : {record['temperature_c']}C, "
              f"{record['humidite_pct']}%, vent {record['vent_kmh']} km/h")

    return transformed


def load_weather(**kwargs):
    """Insere les enregistrements transformes dans PostgreSQL."""
    ti = kwargs["ti"]
    records = ti.xcom_pull(task_ids="transform_weather")

    if not records:
        raise ValueError("Aucun enregistrement a charger")

    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    for r in records:
        hook.run(
            """INSERT INTO meteo (ville, latitude, longitude, temperature_c,
                                  humidite_pct, vent_kmh, code_meteo, date_mesure)
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s)""",
            parameters=(
                r["ville"], r["latitude"], r["longitude"],
                r["temperature_c"], r["humidite_pct"], r["vent_kmh"],
                r["code_meteo"], r["date_mesure"],
            ),
        )
        print(f"[load] {r['ville']} insere")

    print(f"[load] {len(records)} enregistrements charges")


default_args = {
    "owner": "korniti",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="open_meteo_pipeline",
    description="Ingestion Open-Meteo : 3 villes, validation, chargement PostgreSQL",
    default_args=default_args,
    start_date=datetime(2026, 6, 1),
    schedule="@daily",
    catchup=False,
    tags=["tp2a", "meteo", "open-meteo"],
) as dag:

    t_fetch = PythonOperator(task_id="fetch_weather", python_callable=fetch_weather)
    t_transform = PythonOperator(task_id="transform_weather", python_callable=transform_weather)
    t_load = PythonOperator(task_id="load_weather", python_callable=load_weather)

    t_fetch >> t_transform >> t_load
