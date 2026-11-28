# Pipeline ETL: Citi Bike (CSV a BigQuery)

Pipeline de extraccion, transformacion y carga (ETL) que toma datos
abiertos de viajes del sistema de bicicletas compartidas Citi Bike de
Nueva York, los limpia con pandas, y los carga a Google BigQuery.

Este proyecto es parte de mi portafolio de aprendizaje en ingenieria de
datos. El objetivo no es solo que el codigo funcione, sino documentar
las decisiones de diseno detras de cada parte del pipeline.

<p align="center">
  <img src="docs/img/infografia_linkedin.png" alt="Viajes de Citi Bike por hora del dia en febrero 2026: pico de 116,188 viajes a las 17:00 y de 82,916 a las 08:00; 1.2 millones de viajes procesados" width="600">
</p>

<p align="center"><em>Resultado de la primera carga real: febrero 2026, consultado en BigQuery.</em></p>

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

Cada ZIP corresponde a un mes. Los meses con mas de un millon de viajes
vienen partidos en varios CSV dentro del mismo ZIP (por ejemplo
`202602-citibike-tripdata_1.csv` y `_2.csv`); el pipeline acepta todos
los archivos de un mes en una sola corrida. El esquema de columnas
vigente desde febrero de 2021 es:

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
esquema anterior, hasta enero de 2021, usaba columnas como
`tripduration`, `usertype`, `birth year`, `gender`). Este proyecto esta
construido para el esquema vigente desde febrero de 2021. Si descargas
un archivo de antes de esa fecha, el
pipeline fallara con un `SchemaMismatchError` explicito en vez de
procesar datos incorrectos en silencio.

## Reglas de limpieza aplicadas

En `transform.py`, en este orden:

1. Conversion de `started_at` y `ended_at` a tipo datetime, interpretados
   como hora de Nueva York y convertidos a UTC (ver "Zona horaria").
2. Eliminacion de filas con `ride_id` duplicado.
3. Eliminacion de filas con timestamps faltantes.
4. Eliminacion de viajes con duracion menor o igual a cero (error de
   registro, no un viaje real).
5. Calculo de la columna `trip_duration_minutes`.
6. Filtrado de valores no reconocidos en `rideable_type` y `member_casual`.
7. Normalizacion de estaciones: una misma estacion puede venir escrita de
   varias formas, y se unifica para que los conteos por estacion no se
   partan en dos (ver abajo).
8. Columnas de calidad `exceeds_24h` y `missing_end_location`: marcan
   viajes dudosos sin borrarlos (ver "Calidad de datos").

### IDs de estacion

Casi todos los IDs tienen la forma `NNNN.NN`, pero en febrero de 2026
aparecieron 36 estaciones con dos variantes (mismo nombre y ubicacion):

| Variante | Ejemplo | Se normaliza a |
|---|---|---|
| Sin el cero final | `3776.1` | `3776.10` |
| Guion bajo al final, y nombre con un espacio de mas | `5308.04_` | `5308.04` |

Despues de normalizar, cada ID corresponde a exactamente un nombre
(2,241 IDs y 2,241 nombres en febrero). Los IDs con otro formato, como
`HB101` (Hoboken), se dejan igual.

### Zona horaria

Citi Bike publica `started_at` y `ended_at` en hora local de Nueva York,
sin indicar la zona. BigQuery guarda `TIMESTAMP` como un instante en UTC,
y si recibe una hora sin zona asume que ya es UTC: un viaje de las 08:00
en Nueva York quedaria registrado 4 o 5 horas antes.

Por eso `transform.py` localiza las horas a `America/New_York` y las
convierte a UTC antes de cargarlas. Esto ademas corrige la duracion de
los viajes que cruzan el cambio de horario de verano. Dos casos borde:

- **Hora repetida** (noviembre, 01:00-01:59 ocurre dos veces): se asume
  horario de verano. El error maximo es de una hora en unas pocas filas.
- **Hora inexistente** (marzo, 02:00-02:59 no existe): se mueve a las 03:00.

Para consultar en hora local:

```sql
SELECT DATETIME(started_at, "America/New_York") AS started_at_ny
FROM citibike.trips
```

### Calidad de datos: marcar en vez de borrar

El pipeline descarta lo que es un error seguro (duracion negativa, tipo
de bici desconocido). Lo dudoso se conserva y se marca:

| Columna | Significa | Febrero 2026 |
|---|---|---|
| `exceeds_24h` | El viaje dura mas de 24 h | 607 viajes |
| `missing_end_location` | No hay coordenadas de destino | 8,007 viajes |

- **Viajes de mas de 24 h:** 591 duran casi exactamente 25 h, el maximo,
  y casi todos sin destino. Todo indica que el sistema cierra asi las
  bicis no devueltas: la duracion no es un tiempo de viaje real.
- **Viajes sin destino:** la mayoria duran lo normal (mediana de 26
  minutos) y 91% son en bici electrica, que puede dejarse fuera de una
  estacion. Son viajes reales; borrarlos subestimaria la demanda.

Para tiempos de viaje, filtra `exceeds_24h`; para contar demanda, usa
todo:

```sql
SELECT ROUND(AVG(trip_duration_minutes), 2) AS duracion_promedio_min
FROM citibike.trips
WHERE source_month = 202602 AND NOT exceeds_24h  -- 11.15 en vez de 11.89
```

## Carga idempotente por mes

La tabla esta particionada por `source_month`, el mes del archivo de
origen como entero `AAAAMM`. Cada corrida reemplaza solo la particion de
su mes (`trips$202602` con `WRITE_TRUNCATE`), asi que:

- correr el mismo mes dos veces deja la tabla igual que correrlo una vez;
- cargar un mes nuevo no toca los anteriores.

**Por que no se particiona por la fecha de `started_at`:**

1. **El sandbox borraria los datos.** Sus particiones de tiempo expiran a
   los 60 dias contados desde la fecha de la particion, no desde la
   carga. Comprobado con una tabla de prueba: una fila de hace meses se
   carga sin error y desaparece. Las particiones por entero no expiran
   asi (la tabla completa si, a los 60 dias de creada).
2. **Un archivo no es igual a un mes calendario.** El de febrero de 2026
   trae 171 viajes que empezaron en enero y terminaron en febrero.
   Particionando por archivo, lo que se carga y lo que se reemplaza es
   exactamente lo mismo.

Para analizar por fecha se filtra `started_at` (la tabla esta agrupada
por esa columna); filtrar tambien por `source_month` reduce los bytes
leidos.

Como la carga reemplaza el mes completo, el pipeline se detiene antes de
leer datos si los archivos son de meses distintos, estan repetidos, son
de Jersey City (`JC-`), o si en la carpeta hay otro CSV del mismo mes que
no se incluyo. Tambien se niega a cargar un mes con cero filas.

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
City). Descomprime el o los CSV dentro de `data/raw/`.

### 4. Correr el pipeline

Pasa todos los CSV del mes en la misma corrida, con su nombre original
(de ahi se obtiene el mes):

```bash
python -m citibike_etl.pipeline data/raw/202602-citibike-tripdata_1.csv data/raw/202602-citibike-tripdata_2.csv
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
- Modelado adicional de los datos cargados (por ejemplo, con dbt).

## Stack

Python, pandas, google-cloud-bigquery, pytest, GitHub Actions.

## Como se construyo

Desarrolle este proyecto en colaboracion con
[Claude](https://www.anthropic.com/claude) (Anthropic), usandolo como
companero de *pair programming*. Yo defini el alcance, la fuente de
datos y la hoja de ruta, revise y valide cada cambio, y tome las
decisiones finales. Claude aporto propuestas de arquitectura, revision
de codigo y explicaciones de los conceptos detras de cada etapa.

El objetivo no fue solo tener un pipeline que funcione, sino entender
el porque de cada decision. Varias de las mas importantes surgieron al
correr el pipeline contra datos reales y cuestionar los resultados:

- **Zona horaria:** BigQuery estaba guardando como UTC horas que en
  realidad son locales de Nueva York, lo que desplazaba cada viaje
  4 o 5 horas sin generar ningun error.
- **Archivos partidos:** los meses con mas de un millon de viajes
  llegan divididos en varios CSV, algo que la documentacion no deja
  claro.
- **Tipos de datos:** los IDs de estacion como `4404.10` se leen como
  texto para conservarlos tal como se publican. Al revisarlos aparecio
  algo mas: 36 estaciones venian escritas de dos formas (`3776.1` y
  `3776.10` son la misma) y se normalizan antes de cargar.
- **Particiones que desaparecen:** en el sandbox de BigQuery, particionar
  por fecha borra los datos historicos al cargarlos, sin ningun error.

Cada una de estas decisiones esta documentada en este README, en el
codigo y cubierta por pruebas.
