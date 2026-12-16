# Pipeline ETL: Citi Bike (CSV a BigQuery)

Pipeline de extracción, transformación y carga (ETL) que toma los datos
abiertos de viajes de Citi Bike, el sistema de bicicletas compartidas de
Nueva York, los limpia con pandas y los carga a Google BigQuery en una
tabla particionada por mes, con cargas idempotentes.

Es parte de mi portafolio de ingeniería de datos. El objetivo no es solo
que el código funcione, sino documentar las decisiones de diseño detrás de
cada etapa, verificadas con datos reales.

**Stack:** Python · pandas · google-cloud-bigquery · BigQuery · matplotlib · pytest · GitHub Actions

<p align="center">
  <img src="docs/img/infografia_linkedin.png" alt="Promedio de viajes de Citi Bike por día a cada hora, junio–noviembre 2026: de lunes a viernes hay dos picos, 12,423 viajes a las 08:00 y 16,272 a las 17:00; en fin de semana un solo pico de 11,370 a las 14:00. 29.4 millones de viajes procesados, 73% en bici eléctrica, duración mediana de 9 minutos y 2,515 estaciones" width="600">
</p>

<p align="center"><em>Los seis meses del backfill (junio a noviembre de 2026), consultados en BigQuery. La imagen se genera con <code>python -m citibike_etl.infografia</code>.</em></p>

## Arquitectura

```
ZIP del mes (bucket público de Citi Bike) -> download.py -> extract.py -> transform.py -> load.py -> BigQuery
```

Cada etapa vive en su propio módulo, en vez de un solo script. Así la
extracción y la transformación se prueban de forma aislada (ver `tests/`),
sin necesitar una conexión real a Google Cloud.

```
src/citibike_etl/
├── config.py      # rutas, esquema esperado, configuración de BigQuery
├── download.py    # revisa si el mes ya se publicó, descarga el ZIP y extrae sus CSV, validados contra la lista del ZIP
├── extract.py     # lee los CSV, valida columnas y obtiene el mes del nombre del archivo
├── transform.py   # limpieza de datos con pandas
├── load.py        # carga el mes limpio a su partición en BigQuery y lee la huella de una partición
├── pipeline.py    # limpia archivo por archivo, valida el mes y carga; punto de entrada
└── infografia.py  # consulta BigQuery y dibuja la imagen del README (extra opcional [viz])
```

## Fuente de datos

Datos históricos de viajes de Citi Bike, publicados de forma abierta en
https://s3.amazonaws.com/tripdata/index.html

Desde enero de 2024 hay un ZIP por mes (`202606-citibike-tripdata.zip`);
los años anteriores vienen en un solo ZIP anual. Los meses grandes vienen
partidos en varios CSV, y Citi Bike usa dos formatos que alterna sin
aviso (revisé los 35 ZIP mensuales de 2024 a noviembre de 2026):

| | Formato de siempre | Formato nuevo (202604, 202610, 202611) |
|---|---|---|
| Nombre de los CSV | `202606-citibike-tripdata_1.csv` | `202610-citibike-tripdata-part1.csv` |
| Partes | de un millón de filas; la última, el resto | el mes en cuartos (≈1.27 millones de filas cada una en octubre) |
| Compresión del ZIP | ninguna: el ZIP pesa lo mismo que los CSV | deflate: 300 MB de ZIP con 961 MB de CSV |
| `ride_id` | 16 caracteres hexadecimales | número de 19 dígitos (desde 202610) |
| Mes de cada viaje | el mes en que **terminó** | el mes en que **empezó** |

El pipeline acepta los dos formatos, pero no ambos en un mismo mes (ver
"Descarga"). El esquema de columnas, vigente desde febrero de 2021, es el
mismo en los dos:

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
limpios: lo crudo nunca pasa de un archivo. El pico baja de 5.0 a 3.6 GB;
el pipeline final, medido aparte, queda en 3.4 GB. Con el formato nuevo,
cuyas partes traen 27% más filas, octubre de 2026 (5,088,365 viajes en
cuatro partes) quedó en 3.3 GB. Ojo: en ese formato cada parte es un
cuarto del mes, sin tope fijo; un mes de 6 millones de viajes traería
partes de 1.5 millones, así que 3.3 GB no es un máximo garantizado. Produce exactamente el mismo resultado que antes
(comparado con una huella del DataFrame en febrero y junio).

Los tiempos solo sirven para comparar variantes de una misma corrida:
dependen de la carga de la máquina, y en otra sesión el mismo código tardó
el doble. La memoria sí se repite entre corridas.

El texto con pyarrow parecía la opción obvia: reduce a menos de la mitad el
DataFrame ya limpio (2.5 → 1.0 GB). Pero no bajó el pico, que lo marcan
los pasos intermedios: en la medición por etapas, solo deduplicar el mes
con texto pyarrow sumó 0.9 GB. Se descartó por ahora; vale la pena volver a
medirlo con pandas 3, que usa por defecto un tipo de texto respaldado por pyarrow.

### Descarga: la lista del ZIP es la autoridad

`python -m citibike_etl.pipeline --month 202606` descarga el ZIP a
`data/raw/202606/`, lo extrae y corre el mes. Lo que se procesa es lo que
el ZIP dice que trae, no lo que haya en la carpeta:

- **Descarga verificable.** Se escribe en un archivo `.part` y se renombra
  al terminar, así que una descarga cortada nunca parece completa; los
  bytes recibidos se comparan con el `Content-Length`. El ETag de S3 no
  sirve para verificar: en archivos subidos por partes no es el MD5 del
  contenido. Si el ZIP ya está completo, no se vuelve a descargar.
- **Contenido validado antes de extraer.** Todas las entradas deben ser
  CSV del mes, de un solo formato y con numeración continua (1 a N).
  Cualquier otra cosa detiene el pipeline sin extraer nada: una entrada
  extra, una parte faltante, un nombre con carpeta (`../`, `__MACOSX/`).
  Esto último también evita escribir fuera de la carpeta del mes.
- **Sin restos de otra publicación.** Si en la carpeta hay CSV del mes que
  no vienen en el ZIP (por ejemplo `_1.csv` junto a `-part1.csv`), el
  pipeline se detiene en vez de mezclarlos, y no los borra por su cuenta.
- **Integridad.** `zipfile` verifica el CRC-32 de cada CSV al extraerlo, y
  se comprueba el espacio libre en disco antes de empezar. Si el CRC no
  coincide, el ZIP se aparta como `.bad`: con el tamaño correcto, la
  descarga lo daría por bueno y cada reintento fallaría igual.
- **Solo las compresiones que usa Citi Bike.** Se aceptan "sin compresión"
  y deflate. Con BZIP2 o LZMA, `zipfile` descomprime cada bloque entero en
  memoria, y un ZIP malicioso podría agotar la RAM.
- **Errores claros.** Pedir un mes que todavía no se publica da un error
  que lo dice así, en vez de un 404 crudo.

Probado con meses reales de los dos formatos: los CSV de junio extraídos
por el pipeline son idénticos byte a byte a una extracción manual, y en
abril y octubre cada parte trae su encabezado y termina en una fila completa.

### El cambio de mes depende del formato

Medí en qué mes empieza y termina cada viaje (hora de Nueva York) en ocho
meses reales:

| Archivo | Formato | Viajes | Empiezan en el mes | Terminan en el mes |
|---|---|---|---|---|
| 202602 | `_N` | 1,219,444 | 99.986% | **100%** |
| 202604 | `-partN` | 3,860,371 | **100%** | 99.987% |
| 202606 | `_N` | 5,384,468 | 99.988% | **100%** |
| 202607 | `_N` | 4,993,137 | 99.983% | **100%** |
| 202608 | `_N` | 5,246,236 | 99.972% | **100%** |
| 202609 | `_N` | 4,982,855 | 99.989% | **100%** |
| 202610 | `-partN` | 5,088,365 | **100%** | 99.971% |
| 202611 | `-partN` | 3,729,718 | **100%** | 99.993% |

Cada formato asigna los viajes con una regla distinta, y eso afecta a los
que cruzan la medianoche del último día del mes cuando el formato cambia:

- **De `_N` a `-partN`** (septiembre → octubre de 2026): un viaje del 30 de
  septiembre al 1 de octubre no está en ninguno de los dos archivos. El de
  septiembre no trae viajes que terminen en octubre y el de octubre no trae
  viajes que empiecen en septiembre: se pierden.
- **De `-partN` a `_N`** (abril → mayo de 2026): un viaje del 30 de abril
  al 1 de mayo estaría en los dos. Abril trae 512 viajes que terminan en
  mayo; si mayo sigue su regla, también los trae (no lo verifiqué).

Son del orden de cientos a 1,500 viajes por cambio de formato, entre el
0.01% y el 0.03% del mes. Es una estimación hecha con los viajes que cruzan
el fin de mes dentro de cada archivo (de 171 a 1,467): los que se pierden
no se pueden contar, porque no están en ningún archivo. No se corrigen: el pipeline carga cada archivo
tal como se publica, y moverlos entre particiones rompería la carga
idempotente por mes. Para análisis que crucen el cambio de mes, conviene saberlo.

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
nombre: si más del 0.1% de los viajes ni empieza ni termina en ese mes, en
hora de Nueva York, el pipeline se detiene antes de cargar. Se acepta que
empiece o termine porque cada formato usa una regla distinta (ver "El
cambio de mes depende del formato"); en los ocho meses medidos no hay
ningún viaje fuera. Sin esta revisión, un archivo renombrado por error
reemplazaría el mes equivocado. También se niega a
cargar un mes con cero filas, y envía
exactamente las columnas del esquema definido en `load.py`: una columna
nueva en el CSV no se agrega sola a la tabla.

### Datos en el sandbox: demostrativo y reproducible

El proyecto usa el sandbox gratuito de BigQuery, donde cada tabla expira a
los 60 días de creada. Es una decisión consciente: el pipeline es
reproducible, así que la tabla se regenera con un comando cuando se va a
mostrar, sin pagar por mantenerla viva.

### Backfill: seis meses en el sandbox

Para probar la carga a escala cargué de 202606 a 202611 (29.4 millones de
viajes). Elegí estos meses porque:

- **Caben con holgura.** El sandbox da 10 GiB de almacenamiento y los seis
  meses ocupan 4.65 GiB (46.5%), a 169.6 bytes por fila.
- **Son los más recientes y consecutivos**, hasta el último mes publicado.
- **Traen los dos formatos con un solo cambio entre ellos** (septiembre →
  octubre), que pierde algunos viajes pero no duplica ninguno. Abril → mayo
  probablemente los duplicaría (ver "El cambio de mes depende del formato").

| Partición | Formato | Viajes | Tamaño en BigQuery | Más de 24 h | Sin estación final |
|---|---|---|---|---|---|
| 202606 | `_N` | 5,384,468 | 908 MB | 1,229 | 14,190 |
| 202607 | `_N` | 4,993,137 | 842 MB | 1,129 | 15,162 |
| 202608 | `_N` | 5,246,236 | 886 MB | 1,263 | 14,733 |
| 202609 | `_N` | 4,982,855 | 841 MB | 1,070 | 14,554 |
| 202610 | `-partN` | 5,088,365 | 873 MB | 966 | 14,292 |
| 202611 | `-partN` | 3,729,718 | 639 MB | 824 | 12,264 |
| **Total** | | **29,424,779** | **4.99 GB** | | |

Cómo verifiqué la carga:

- Las filas de cada partición en BigQuery (`INFORMATION_SCHEMA.PARTITIONS`)
  son las mismas que el log reporta como limpias, mes por mes. En los seis
  meses no se descartó ninguna fila ni hubo horas ilegibles.
- Ningún `ride_id` se repite en toda la tabla, ni dentro de un mes ni entre
  particiones:

```sql
SELECT COUNT(*) AS ride_id_repetidos  -- 0
FROM (
  SELECT ride_id
  FROM citibike.trips
  GROUP BY ride_id
  HAVING COUNT(*) > 1
)
```

- Antes de cargar borré la tabla anterior (solo tenía febrero), porque
  recargar particiones no reinicia el reloj del sandbox. La tabla nueva se
  creó el 2026-12-13 y expira el 2027-02-11.

Con los ZIP ya descargados, los seis meses tardaron 13.7 minutos en mi
equipo, entre 1.5 y 3 minutos por mes. Se cargaron corriendo `--month`
seis veces en serie (ver "Cómo correrlo"). No agregué una opción
`--months` porque el backfill orquestado lo hará Airflow llamando a la
misma función mes por mes: serían dos implementaciones de lo mismo.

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
agrega pytest y pip-audit, y el extra `[viz]` agrega matplotlib, que solo
hace falta para regenerar la infografía (`pip install -e ".[dev,viz]"`).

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

### 3. Correr un mes

El pipeline descarga el ZIP del mes (desde 202401), lo extrae en
`data/raw/AAAAMM/` y lo carga:

```bash
python -m citibike_etl.pipeline --month 202606
```

Si ya tienes los CSV, pásalos todos en la misma corrida, con su nombre
original (de ahí se obtiene el mes):

```bash
python -m citibike_etl.pipeline data/raw/202602-citibike-tripdata_1.csv data/raw/202602-citibike-tripdata_2.csv
```

### 4. Backfill de varios meses

Corre `--month` una vez por mes, en serie, y se detiene en el primer
error. Cada carga es idempotente, así que repetir un mes solo reemplaza su
partición:

```bash
for mes in 202606 202607 202608 202609 202610 202611; do
  python -m citibike_etl.pipeline --month "$mes" || break
done
```

Los meses van en serie y no en paralelo porque cada uno usa hasta ~3.6 GB
de RAM (ver "Memoria: un archivo a la vez").

### 5. Regenerar la infografía

Con la tabla ya cargada, consulta BigQuery (1.6 GiB procesados para los
seis meses, medidos con un *dry run*; dentro de la cuota gratuita) y
reescribe `docs/img/infografia_linkedin.png`:

```bash
python -m citibike_etl.infografia
```

Antes de dibujar comprueba que la tabla tenga todos los meses entre el
primero y el último: con un hueco, el promedio por día saldría bajo sin
ningún error. Al terminar imprime el texto alternativo de la imagen con
las cifras nuevas; pégalo en el `alt` de la imagen al inicio de este README
para que no se quede con datos viejos.

### 6. Correr las pruebas

```bash
pytest -v
```

Las pruebas usan un CSV pequeño e inventado (`tests/fixtures/sample_trips.csv`)
y casos construidos a mano para cada regla de limpieza. La descarga se
prueba con un servidor simulado y ZIP pequeños creados en cada prueba, y la
carga y la infografía con un cliente de BigQuery simulado: no se descarga el
dataset real ni se conecta a Google Cloud.

## Integración continua

Cada push y pull request a `main` corre en GitHub Actions
(`.github/workflows/ci.yml`):

- la suite de pruebas en Python 3.10, 3.11, 3.12 y 3.13;
- una auditoría de dependencias con `pip-audit`, que falla si alguna tiene
  una vulnerabilidad conocida;
- un job aparte que construye la imagen de Airflow (`airflow/Dockerfile`) y
  corre dentro de ella las pruebas del DAG (`airflow/tests/`): falla si la
  imagen deja de construirse o si el DAG no carga.

Dependabot propone cada semana actualizaciones de dependencias y de acciones.

## Próximos pasos

- Orquestación con Apache Airflow (programación, reintentos, monitoreo),
  demostrada repitiendo el backfill de 202606 a 202611: una segunda corrida
  debe dejar la tabla igual.
- Soporte para los ZIP anuales de antes de 2024, que tienen otra estructura.
- Guardar el ETag de cada ZIP para detectar si Citi Bike vuelve a publicar
  un mes con el mismo tamaño (hoy solo se compara el tamaño).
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
- **Dos formatos sin aviso:** al automatizar la descarga, los meses que
  parecían incompletos en el bucket resultaron venir comprimidos y con otro
  formato de nombre, que el pipeline rechazaba. Al medirlos apareció que
  ese formato asigna los viajes por su inicio y no por su fin; la
  validación del mes se rediseñó para aceptar las dos reglas.
- **Particiones que desaparecen:** en el sandbox de BigQuery, particionar
  por fecha borra los datos históricos al cargarlos, sin ningún error.
- **Revisión independiente:** una revisión con un agente separado encontró
  dos casos en que se perdían viajes sin aviso (horas con formatos
  mezclados y el cambio de horario de noviembre). Se corrigieron y quedaron
  cubiertos por pruebas. Una segunda revisión notó que, al procesar el mes
  archivo por archivo, el umbral de horas ilegibles había pasado a medirse
  por archivo; volvió a medirse sobre el mes.
- **Una imagen que se pueda repetir:** el script de la primera infografía
  vivía fuera del repo y se perdió, y la imagen quedó con datos viejos.
  Ahora es un módulo versionado y probado que la regenera desde BigQuery.
- **Medir antes de optimizar:** para un mes de verano, la optimización que
  parecía obvia (texto con pyarrow) no bajó el pico de memoria; procesar
  archivo por archivo sí, de 5.0 a 3.6 GB.

Cada una de estas decisiones está documentada en este README, en el código
y cubierta por pruebas.
