# TP 2A - Ingestion API Open-Meteo

Pipeline qui appelle la vraie API Open-Meteo pour 3 villes, transforme les donnees et les charge dans PostgreSQL.

---

## Lancer

```bash
cd tp2a_ingestion_meteo
docker compose up -d
```

http://localhost:8080 (admin / admin)

---

## Le DAG : open_meteo_pipeline

```
fetch_weather  -->  transform_weather  -->  load_weather
```

| Tache             | Ce qu'elle fait                                             |
|-------------------|-------------------------------------------------------------|
| fetch_weather     | Appelle l'API Open-Meteo pour Paris, Lyon, Marseille        |
| transform_weather | Extrait les champs utiles et structure pour la table cible  |
| load_weather      | Insere dans PostgreSQL                                      |

---

## Champs retenus

| Champ API (brut)          | Champ table (prepare)  | Justification                              |
|---------------------------|------------------------|--------------------------------------------|
| temperature_2m            | temperature_c          | Temperature au sol, indicateur principal    |
| relative_humidity_2m      | humidite_pct           | Humidite relative, utile pour confort/alerte|
| wind_speed_10m            | vent_kmh               | Vent a 10m, pertinent pour previsions       |
| weather_code              | code_meteo             | Code WMO, permet de qualifier le temps      |
| time                      | date_mesure            | Horodatage exact de la mesure               |

Champs ajoutes par le pipeline : ville, latitude, longitude (contexte geographique).

Champs API ignores : elevation, timezone, utc_offset (non pertinents pour le besoin metier).

---

## Table PostgreSQL

```sql
CREATE TABLE meteo (
    id SERIAL PRIMARY KEY,
    ville VARCHAR(100) NOT NULL,
    latitude NUMERIC(7,4) NOT NULL,
    longitude NUMERIC(7,4) NOT NULL,
    temperature_c NUMERIC(5,2) NOT NULL,
    humidite_pct INTEGER NOT NULL,
    vent_kmh NUMERIC(5,2) NOT NULL,
    code_meteo INTEGER NOT NULL,
    date_mesure TIMESTAMP NOT NULL,
    created_at TIMESTAMP DEFAULT NOW()
);
```

---

## Verifier les donnees

```bash
docker exec -it tp2a_ingestion_meteo-postgres-1 psql -U airflow -d meteo -c "SELECT ville, temperature_c, humidite_pct, vent_kmh, date_mesure FROM meteo;"
```

---

## Arreter

```bash
docker compose down
```
