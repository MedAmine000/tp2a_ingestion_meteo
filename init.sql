CREATE TABLE IF NOT EXISTS meteo (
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
