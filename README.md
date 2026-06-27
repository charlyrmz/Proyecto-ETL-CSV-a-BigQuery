# Pipeline ETL: Citi Bike (CSV a BigQuery)

Pipeline de extraccion, transformacion y carga (ETL) que toma datos
abiertos de viajes del sistema de bicicletas compartidas Citi Bike de
Nueva York, los limpia con pandas, y los carga a Google BigQuery.

Este proyecto es parte de mi portafolio de aprendizaje en ingenieria de
datos. El objetivo no es solo que el codigo funcione, sino documentar
las decisiones de diseno detras de cada parte del pipeline.

## Arquitectura

```
CSV (Citi Bike S3 bucket) -> extract.py -> transform.py -> load.py -> BigQuery
```

El proyecto separa cada etapa del ETL en su propio modulo, en vez de un
solo script. Esto permite probar la logica de extraccion y
transformacion de forma aislada (ver `tests/`), sin necesitar una
conexion real a Google Cloud para correr las pruebas.

```
src/citibike_etl/
├── config.py      # rutas, esquema esperado, configuracion de BigQuery
├── extract.py      # lee el CSV y valida que tenga las columnas esperadas
├── transform.py    # limpieza de datos con pandas
├── load.py         # carga el DataFrame limpio a BigQuery
└── pipeline.py      # une las tres etapas, punto de entrada por linea de comandos
```

## Fuente de datos

Datos historicos de viajes de Citi Bike, publicados de forma abierta
en: https://s3.amazonaws.com/tripdata/index.html

Cada archivo corresponde a un mes. El esquema de columnas vigente desde
2020 es:

| Columna | Tipo | Descripcion |
|---|---|---|
| `ride_id` | string | identificador unico del viaje |
| `rideable_type` | string | tipo de bicicleta (classic_bike, electric_bike, docked_bike) |
| `started_at` | datetime | inicio del viaje |
| `ended_at` | datetime | fin del viaje |
| `start_station_name`, `start_station_id` | string | estacion de origen |
| `end_station_name`, `end_station_id` | string | estacion de destino |
| `start_lat`, `start_lng` | float | coordenadas de origen |
| `end_lat`, `end_lng` | float | coordenadas de destino |
| `member_casual` | string | tipo de usuario (member o casual) |

Nota: Citi Bike ha usado esquemas distintos en distintas epocas (el
esquema 2013-2019 usaba columnas como `tripduration`, `usertype`,
`birth year`, `gender`). Este proyecto esta construido para el esquema
vigente desde 2020. Si descargas un archivo de antes de esa fecha, el
pipeline fallara con un `SchemaMismatchError` explicito en vez de
procesar datos incorrectos en silencio.

## Reglas de limpieza aplicadas

En `transform.py`, en este orden:

1. Conversion de `started_at` y `ended_at` a tipo datetime.
2. Eliminacion de filas con `ride_id` duplicado.
3. Eliminacion de filas con timestamps faltantes.
4. Eliminacion de viajes con duracion menor o igual a cero (error de
   registro, no un viaje real).
5. Calculo de la columna `trip_duration_minutes`.
6. Filtrado de valores no reconocidos en `rideable_type` y `member_casual`.

## Como correrlo

### 1. Instalacion

```bash
git clone https://github.com/charlyrmz/Proyecto-ETL-CSV-a-BigQuery.git
cd Proyecto-ETL-CSV-a-BigQuery
python -m venv .venv
source .venv/bin/activate  # En Windows: .venv\Scripts\activate
pip install -r requirements.txt
pip install -e .
```

### 2. Configuracion de Google Cloud

Este proyecto usa el sandbox gratuito de BigQuery, que no requiere
tarjeta de credito. Pasos:

1. Crea un proyecto en https://console.cloud.google.com
2. Abre BigQuery dentro de ese proyecto; el sandbox se activa solo, sin
   pedir datos de pago.
3. Crea una cuenta de servicio con permisos de BigQuery (rol minimo
   recomendado: `BigQuery Data Editor` + `BigQuery Job User`) y
   descarga su llave en formato JSON.
4. Copia `.env.example` como `.env` y completa tus valores:

```bash
cp .env.example .env
```

### 3. Descargar un mes de datos

Desde https://s3.amazonaws.com/tripdata/index.html, descarga el zip de
un mes (evita los archivos que empiezan con `JC`, esos son de Jersey
City). Descomprime el CSV dentro de `data/raw/`.

### 4. Correr el pipeline

```bash
python -m citibike_etl.pipeline data/raw/202505-citibike-tripdata.csv
```

### 5. Correr las pruebas

```bash
pytest -v
```

Las pruebas usan un CSV pequeno e inventado (`tests/fixtures/sample_trips.csv`)
con casos disenados a mano para cada regla de limpieza. No se
descarga ni se usa el dataset real durante las pruebas.

## Integracion continua

Cada push a `main` corre automaticamente la suite de pruebas via
GitHub Actions (ver `.github/workflows/ci.yml`).

## Proximos pasos

Este proyecto se actualizara en iteraciones futuras para incorporar:

- Orquestacion con Apache Airflow (programacion, reintentos, monitoreo).
- Carga incremental de varios meses con `WRITE_APPEND` en vez de
  `WRITE_TRUNCATE`.
- Modelado adicional de los datos cargados (por ejemplo, con dbt).

## Stack

Python, pandas, google-cloud-bigquery, pytest, GitHub Actions.
