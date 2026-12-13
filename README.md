# Pipeline ETL: Citi Bike (CSV a BigQuery)

Pipeline de extracción, transformación y carga (ETL) que toma los datos
abiertos de viajes de Citi Bike, el sistema de bicicletas compartidas de
Nueva York, los limpia con pandas y los carga a Google BigQuery en una
tabla particionada por mes, con cargas idempotentes.

Es parte de mi portafolio de ingeniería de datos. El objetivo no es solo
que el código funcione, sino documentar las decisiones de diseño detrás de
cada etapa, verificadas con datos reales.

**Stack:** Python · pandas · google-cloud-bigquery · BigQuery · pytest · GitHub Actions

<p align="center">
  <img src="docs/img/infografia_linkedin.png" alt="Viajes de Citi Bike por hora del día en febrero 2026: pico de 116,188 viajes a las 17:00 y de 82,916 a las 08:00; 1.2 millones de viajes procesados" width="600">
</p>

<p align="center"><em>Resultado de la primera carga real: febrero 2026, consultado en BigQuery.</em></p>

## Arquitectura

```
CSV (bucket público de Citi Bike) -> extract.py -> transform.py -> load.py -> BigQuery
```

Cada etapa vive en su propio módulo, en vez de un solo script. Así la
extracción y la transformación se prueban de forma aislada (ver `tests/`),
sin necesitar una conexión real a Google Cloud.

```
src/citibike_etl/
├── config.py      # rutas, esquema esperado, configuración de BigQuery
├── extract.py     # lee los CSV, valida columnas y obtiene el mes del nombre del archivo
├── transform.py   # limpieza de datos con pandas
├── load.py        # carga el mes limpio a su partición en BigQuery
└── pipeline.py    # limpia archivo por archivo, valida el mes y carga; punto de entrada
```

## Fuente de datos

Datos históricos de viajes de Citi Bike, publicados de forma abierta en
https://s3.amazonaws.com/tripdata/index.html

Cada ZIP corresponde a un mes. Los meses con más de un millón de viajes
vienen partidos en varios CSV dentro del mismo ZIP (por ejemplo
`202602-citibike-tripdata_1.csv` y `_2.csv`); el pipeline acepta todos los
archivos de un mes en una sola corrida. El esquema de columnas vigente
desde febrero de 2021 es:

| Columna | Tipo | Descripción |
|---|---|---|
| `ride_id` | string | identificador único del viaje |
| `rideable_type` | string | tipo de bicicleta (classic_bike, electric_bike, docked_bike) |
| `started_at` | datetime | inicio del viaje |
| `ended_at` | datetime | fin del viaje |
| `start_station_name`, `start_station_id` | string | estación de origen |
| `end_station_name`, `end_station_id` | string | estación de destino |
| `start_lat`, `start_lng` | float | coordenadas de origen |
| `end_lat`, `end_lng` | float | coordenadas de destino |
| `member_casual` | string | tipo de usuario (member o casual) |

Citi Bike ha usado esquemas distintos en distintas épocas: el anterior,
hasta enero de 2021, tenía columnas como `tripduration`, `usertype`,
`birth year` y `gender`. Si se le pasa un archivo con otro esquema, el
pipeline falla con un `SchemaMismatchError` explícito en vez de procesar
datos incorrectos en silencio.

## Decisiones de diseño

### Reglas de limpieza

En `transform.py`, en este orden, aplicadas a cada CSV del mes por
separado (ver "Memoria"):

1. Conversión de `started_at` y `ended_at` a datetime, interpretados como
   hora de Nueva York y convertidos a UTC (ver "Zona horaria"). Si más del
   0.1% de las horas del mes no se pueden leer, el pipeline se detiene: lo
   más probable es un cambio de formato, y es mejor parar que perder filas.
   El umbral se mide sobre el mes completo, no por archivo: si no, un último
   CSV chico con unas cuantas horas ilegibles detendría todo el mes.
2. Eliminación de filas con timestamps faltantes.
3. Cálculo de la columna `trip_duration_minutes`.
4. Eliminación de viajes con duración menor o igual a cero (error de
   registro, no un viaje real).
5. Filtrado de valores no reconocidos en `rideable_type` y `member_casual`;
   se avisan en el log para notar si Citi Bike agrega una categoría nueva.
6. Eliminación de filas sin `ride_id`.
7. Eliminación de `ride_id` duplicados. Va después de las validaciones:
   si de un viaje llegan una copia inválida y una válida, se conserva la válida.
8. Normalización de estaciones (ver abajo).
9. Columnas de calidad `exceeds_24h` y `missing_end_location`, que marcan
   viajes dudosos sin borrarlos (ver "Calidad de datos").

Al unir los CSV del mes se vuelven a quitar los `ride_id` duplicados, por si
un viaje viniera en dos archivos. El log registra cuántas filas descarta cada regla.

### Memoria: un archivo a la vez

Un mes de verano es cuatro veces más grande que febrero: junio de 2026
trae 5,384,468 viajes en seis CSV. Leer el mes completo y limpiarlo después
obliga a tener todo el mes en crudo en memoria al mismo tiempo. Medí cuatro
variantes con junio, sin subir a BigQuery pero incluyendo la conversión a
Parquet que hace la carga (pico de memoria comprometida del proceso):

| Variante | Pico de memoria | Tiempo |
|---|---|---|
| Todo el mes junto (antes) | 5.04 GB | 65 s |
| Todo el mes junto, texto como `string[pyarrow]` | 5.04 GB | 40 s |
| Archivo por archivo, texto como `string[pyarrow]` | 3.95 GB | 34 s |
| **Archivo por archivo (elegida)** | **3.61 GB** | 49 s |

Se eligió leer y limpiar cada CSV por separado y unir solo los resultados
limpios: lo crudo nunca pasa de un archivo, que Citi Bike corta en un millón
de filas. El pico baja de 5.0 a 3.6 GB; el pipeline final, medido aparte,
queda en 3.4 GB. Produce exactamente el mismo resultado que antes
(comparado con una huella del DataFrame en febrero y junio).

Los tiempos solo sirven para comparar variantes de una misma corrida:
dependen de la carga de la máquina, y en otra sesión el mismo código tardó
el doble. La memoria sí se repite entre corridas.

El texto con pyarrow parecía la opción obvia: reduce a menos de la mitad el
DataFrame ya limpio (2.5 → 1.0 GB). Pero no bajó el pico, que lo marcan
los pasos intermedios: en la medición por etapas, solo deduplicar el mes
con texto pyarrow sumó 0.9 GB. Se descartó por ahora; vale la pena volver a
medirlo con pandas 3, que usa por defecto un tipo de texto respaldado por pyarrow.

### IDs de estación

Los IDs se leen como texto: si pandas los interpreta como números, `4404.10`
se convierte en `4404.1` y deja de ser el ID publicado. Casi todos tienen la
forma `NNNN.NN`, pero en febrero de 2026 aparecieron 36 estaciones con dos
variantes (mismo nombre y ubicación):

| Variante | Ejemplo | Se normaliza a |
|---|---|---|
| Sin el cero final | `3776.1` | `3776.10` |
| Guion bajo al final, y nombre con un espacio de más | `5308.04_` | `5308.04` |

Después de normalizar, cada ID corresponde a exactamente un nombre
(2,241 IDs y 2,241 nombres en febrero). Los IDs con otro formato, como
`HB101` (Hoboken), se dejan igual; los que quedan vacíos se guardan como nulos.

### Zona horaria

Citi Bike publica `started_at` y `ended_at` en hora local de Nueva York,
sin indicar la zona. BigQuery guarda `TIMESTAMP` como un instante en UTC,
y si recibe una hora sin zona asume que ya es UTC: un viaje de las 08:00
en Nueva York quedaría registrado 4 o 5 horas antes.

Por eso `transform.py` localiza las horas a `America/New_York` y las
convierte a UTC antes de cargarlas. Esto además corrige la duración de los
viajes que cruzan el cambio de horario. Dos casos borde:

- **Hora inexistente** (marzo, 02:00–02:59 no existe): se mueve a las 03:00.
- **Hora repetida** (noviembre, 01:00–01:59 ocurre dos veces): se asume
  horario de verano, salvo que el fin del viaje quede antes del inicio;
  entonces el fin es la hora estándar. Así, 01:50 → 01:10 es un viaje de
  20 minutos y no uno de −40 que se borraría. En los viajes que siguen
  siendo ambiguos, el error máximo es de una hora.

Para consultar en hora local:

```sql
SELECT DATETIME(started_at, "America/New_York") AS started_at_ny
FROM citibike.trips
```

### Calidad de datos: marcar en vez de borrar

El pipeline descarta lo que es un error seguro (duración negativa, tipo de
bici desconocido). Lo dudoso se conserva y se marca:

| Columna | Significa | Febrero 2026 |
|---|---|---|
| `exceeds_24h` | El viaje dura más de 24 h | 607 viajes |
| `missing_end_location` | No hay coordenadas de destino | 8,007 viajes |

- **Viajes de más de 24 h:** 591 duran casi exactamente 25 h, el máximo, y
  casi todos sin destino. Todo indica que el sistema cierra así las bicis
  no devueltas (es una interpretación de los datos, no algo documentado por
  Citi Bike): la duración no es un tiempo de viaje real.
- **Viajes sin destino:** la mayoría duran lo normal (mediana de 26
  minutos) y 91% son en bici eléctrica, que puede dejarse fuera de una
  estación. Son viajes reales; borrarlos subestimaría la demanda.

Para tiempos de viaje, filtra `exceeds_24h`; para contar demanda, usa todo:

```sql
SELECT ROUND(AVG(trip_duration_minutes), 2) AS duracion_promedio_min
FROM citibike.trips
WHERE source_month = 202602 AND NOT exceeds_24h  -- 11.15 en vez de 11.89
```

### Carga idempotente por mes

La tabla está particionada por `source_month`, el mes del archivo de
origen como entero `AAAAMM`, y agrupada (clustering) por `started_at`. Cada
corrida reemplaza solo la partición de su mes (`trips$202602` con
`WRITE_TRUNCATE`), así que:

- correr el mismo mes dos veces deja la tabla igual que correrlo una vez;
- cargar un mes nuevo no toca los anteriores.

**Por qué no se particiona por la fecha de `started_at`:**

1. **El sandbox borraría los datos.** Sus particiones de tiempo expiran a
   los 60 días contados desde la fecha de la partición, no desde la carga.
   Comprobado con una tabla de prueba: una fila de hace meses se carga sin
   error y desaparece. Las particiones por entero no expiran así.
2. **Un archivo no es igual a un mes calendario.** El de febrero de 2026
   trae 171 viajes que empezaron en enero y terminaron en febrero.
   Particionando por archivo, lo que se carga y lo que se reemplaza es
   exactamente lo mismo.

Como la carga reemplaza el mes completo, el pipeline se detiene antes de
leer datos si los archivos son de meses distintos, están repetidos, son de
Jersey City (`JC-`), o si en la carpeta hay otro CSV del mismo mes que no
se incluyó. Después de limpiar, comprueba que el contenido corresponda al
nombre: Citi Bike asigna cada viaje al mes en que terminó (en febrero y
junio de 2026, el 100% de `ended_at` cae en el mes del archivo), así que si
más del 0.1% de los viajes termina fuera de ese mes, en hora de Nueva York,
el pipeline se detiene antes de cargar. Sin esta revisión, un archivo
renombrado por error reemplazaría el mes equivocado. También se niega a
cargar un mes con cero filas, y envía
exactamente las columnas del esquema definido en `load.py`: una columna
nueva en el CSV no se agrega sola a la tabla.

### Datos en el sandbox: demostrativo y reproducible

El proyecto usa el sandbox gratuito de BigQuery, donde cada tabla expira a
los 60 días de creada. Es una decisión consciente: el pipeline es
reproducible, así que la tabla se regenera con un comando cuando se va a
mostrar, sin pagar por mantenerla viva.

## Cómo correrlo

### 1. Instalación

```bash
git clone https://github.com/charlyrmz/Proyecto-ETL-CSV-a-BigQuery.git
cd Proyecto-ETL-CSV-a-BigQuery
python -m venv .venv
source .venv/bin/activate  # En Windows: .venv\Scripts\activate
pip install -e ".[dev]"
```

Las dependencias están declaradas en `pyproject.toml`; el extra `[dev]`
agrega pytest y pip-audit.

### 2. Configuración de Google Cloud

1. Crea un proyecto en https://console.cloud.google.com
2. Abre BigQuery dentro de ese proyecto; el sandbox se activa solo, sin
   pedir datos de pago.
3. Configura las credenciales. La opción más simple y segura para uso
   local son las credenciales de tu propio usuario (ADC):
   `gcloud auth application-default login`. Si prefieres una cuenta de
   servicio, dale `BigQuery Job User` en el proyecto y `BigQuery Data
   Editor` solo sobre el dataset, no sobre todo el proyecto.
4. Copia `.env.example` como `.env` y completa tus valores:

```bash
cp .env.example .env
```

### 3. Descargar un mes de datos

Desde https://s3.amazonaws.com/tripdata/index.html, descarga el ZIP de un
mes (evita los que empiezan con `JC`, que son de Jersey City) y
descomprime el o los CSV dentro de `data/raw/`.

### 4. Correr el pipeline

Pasa todos los CSV del mes en la misma corrida, con su nombre original
(de ahí se obtiene el mes):

```bash
python -m citibike_etl.pipeline data/raw/202602-citibike-tripdata_1.csv data/raw/202602-citibike-tripdata_2.csv
```

### 5. Correr las pruebas

```bash
pytest -v
```

Las pruebas usan un CSV pequeño e inventado (`tests/fixtures/sample_trips.csv`)
y casos construidos a mano para cada regla de limpieza. La carga se prueba
con un cliente de BigQuery simulado: no se descarga el dataset real ni se
conecta a Google Cloud.

## Integración continua

Cada push y pull request a `main` corre en GitHub Actions
(`.github/workflows/ci.yml`):

- la suite de pruebas en Python 3.10, 3.11, 3.12 y 3.13;
- una auditoría de dependencias con `pip-audit`, que falla si alguna tiene
  una vulnerabilidad conocida.

Dependabot propone cada semana actualizaciones de dependencias y de acciones.

## Próximos pasos

- Descarga y descompresión automática del ZIP mensual.
- Backfill de varios meses históricos para probar la carga a escala.
- Orquestación con Apache Airflow (programación, reintentos, monitoreo),
  demostrada con ese backfill.
- Modelado adicional de los datos cargados (por ejemplo, con dbt).

## Cómo se construyó

Desarrollé este proyecto en colaboración con
[Claude](https://www.anthropic.com/claude) (Anthropic), usándolo como
compañero de *pair programming*. Yo definí el alcance, la fuente de datos
y la hoja de ruta, revisé y validé cada cambio, y tomé las decisiones
finales. Claude aportó propuestas de arquitectura, revisión de código y
explicaciones de los conceptos detrás de cada etapa.

El objetivo no fue solo tener un pipeline que funcione, sino entender el
porqué de cada decisión. Varias de las más importantes surgieron al correr
el pipeline contra datos reales y cuestionar los resultados:

- **Zona horaria:** BigQuery estaba guardando como UTC horas que en
  realidad son locales de Nueva York, lo que desplazaba cada viaje 4 o 5
  horas sin generar ningún error.
- **Archivos partidos:** los meses con más de un millón de viajes llegan
  divididos en varios CSV, algo que la documentación no deja claro.
- **Tipos de datos:** los IDs de estación como `4404.10` se leen como texto
  para conservarlos tal como se publican. Al revisarlos apareció algo más:
  36 estaciones venían escritas de dos formas (`3776.1` y `3776.10` son la
  misma) y se normalizan antes de cargar.
- **Particiones que desaparecen:** en el sandbox de BigQuery, particionar
  por fecha borra los datos históricos al cargarlos, sin ningún error.
- **Revisión independiente:** una revisión con un agente separado encontró
  dos casos en que se perdían viajes sin aviso (horas con formatos
  mezclados y el cambio de horario de noviembre). Se corrigieron y quedaron
  cubiertos por pruebas. Una segunda revisión notó que, al procesar el mes
  archivo por archivo, el umbral de horas ilegibles había pasado a medirse
  por archivo; volvió a medirse sobre el mes.
- **Medir antes de optimizar:** para un mes de verano, la optimización que
  parecía obvia (texto con pyarrow) no bajó el pico de memoria; procesar
  archivo por archivo sí, de 5.0 a 3.6 GB.

Cada una de estas decisiones está documentada en este README, en el código
y cubierta por pruebas.
