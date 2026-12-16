"""
Etapa de carga (Load) del pipeline ETL.

Usa el cliente oficial google-cloud-bigquery y su metodo
load_table_from_dataframe. No usamos pandas.to_gbq ni pandas-gbq aqui:
ese envoltorio esta pensado mas para analisis exploratorio que para
cargas de pipelines, y el cliente oficial nos da control explicito
sobre el schema y el write_disposition.

Nota para quien revise este codigo: los tests de este modulo usan un
cliente de BigQuery simulado (ver tests/test_load.py), para que CI nunca
intente conectarse a una cuenta real de Google Cloud.
"""

from __future__ import annotations

import pandas as pd
from google.cloud import bigquery

from citibike_etl.config import BigQueryConfig

# Columna de particion: el mes del archivo de origen, como entero AAAAMM.
PARTITION_FIELD = "source_month"

# Particion por rango de enteros. El rango va de enero de 2021 (inclusive)
# a enero de 2031 (exclusive), dentro del limite de 10,000 particiones.
#
# No particionamos por la fecha de started_at por dos razones:
# 1. El sandbox de BigQuery borra las particiones de tiempo con mas de 60
#    dias, contados desde la FECHA DE LA PARTICION: los viajes de hace
#    meses desaparecen al cargarlos, sin ningun error.
# 2. El archivo de un mes trae viajes que empezaron el mes anterior (los
#    que terminaron ya en el mes del archivo). Si la particion es el
#    archivo, lo que se carga y lo que se reemplaza es exactamente lo mismo.
RANGE_PARTITIONING = bigquery.RangePartitioning(
    field=PARTITION_FIELD,
    range_=bigquery.PartitionRange(start=202101, end=203101, interval=1),
)

# Definimos el esquema de forma explicita en vez de dejar que BigQuery
# lo infiera. Esto evita sorpresas si una columna llega vacia en todas
# las filas de un mes en particular (pandas podria inferir el tipo
# incorrecto a partir de un DataFrame con muchos nulos).
TABLE_SCHEMA = [
    bigquery.SchemaField("ride_id", "STRING"),
    bigquery.SchemaField("rideable_type", "STRING"),
    bigquery.SchemaField("started_at", "TIMESTAMP"),
    bigquery.SchemaField("ended_at", "TIMESTAMP"),
    bigquery.SchemaField("start_station_name", "STRING"),
    bigquery.SchemaField("start_station_id", "STRING"),
    bigquery.SchemaField("end_station_name", "STRING"),
    bigquery.SchemaField("end_station_id", "STRING"),
    bigquery.SchemaField("start_lat", "FLOAT64"),
    bigquery.SchemaField("start_lng", "FLOAT64"),
    bigquery.SchemaField("end_lat", "FLOAT64"),
    bigquery.SchemaField("end_lng", "FLOAT64"),
    bigquery.SchemaField("member_casual", "STRING"),
    bigquery.SchemaField("trip_duration_minutes", "FLOAT64"),
    bigquery.SchemaField(PARTITION_FIELD, "INT64"),
    bigquery.SchemaField("exceeds_24h", "BOOL"),
    bigquery.SchemaField("missing_end_location", "BOOL"),
]


def ensure_dataset(client: bigquery.Client, config: BigQueryConfig) -> None:
    """
    Crea el dataset destino si todavia no existe.

    load_table_from_dataframe crea la tabla automaticamente, pero NO el
    dataset que la contiene: sin este paso la primera carga falla con
    "404 Not found: Dataset". exists_ok=True hace la operacion
    idempotente, asi que es seguro llamarla en cada corrida.
    """
    dataset = bigquery.Dataset(config.full_dataset_id)
    dataset.location = config.location
    client.create_dataset(dataset, exists_ok=True)


def ensure_table(client: bigquery.Client, config: BigQueryConfig) -> None:
    """
    Crea la tabla particionada si todavia no existe.

    Si ya existe con otra particion (por ejemplo, una tabla creada por una
    version anterior de este pipeline), falla con un mensaje claro:
    BigQuery no permite cambiar la particion de una tabla existente.
    """
    table = bigquery.Table(config.full_table_id, schema=TABLE_SCHEMA)
    table.range_partitioning = RANGE_PARTITIONING
    # Dentro de cada mes, ordena por fecha: una consulta que filtre por
    # started_at lee menos bytes.
    table.clustering_fields = ["started_at"]
    table = client.create_table(table, exists_ok=True)

    partitioning = table.range_partitioning
    if partitioning is None or partitioning.field != PARTITION_FIELD:
        raise RuntimeError(
            f"La tabla {config.full_table_id} ya existe, pero no esta particionada "
            f"por {PARTITION_FIELD}. Borrala y vuelve a cargar los meses, o usa otro "
            "nombre en BQ_TABLE_ID."
        )


def resumen_particion(client: bigquery.Client, config: BigQueryConfig, month: int) -> dict | None:
    """
    Huella de la particion de un mes en la tabla de viajes.

    Devuelve {"filas", "bytes", "modificada"} o None si la particion no
    existe. Lee INFORMATION_SCHEMA.PARTITIONS, donde partition_id es el
    texto "AAAAMM" (particion por rango de enteros sobre source_month).

    No importa download._check_month: esa funcion rechaza meses anteriores
    a 2024, regla de la descarga y no de la carga.
    """
    if isinstance(month, bool) or not isinstance(month, int):
        raise ValueError(f"Mes no valido: {month!r}. Se espera un entero AAAAMM, por ejemplo 202606.")
    year, month_number = divmod(month, 100)
    if not (1000 <= year <= 9999 and 1 <= month_number <= 12):
        raise ValueError(f"Mes no valido: {month}. Se espera un entero AAAAMM, por ejemplo 202606.")

    # Un identificador no puede ser parametro de consulta. project_id y
    # dataset_id son seguros aqui porque BigQueryConfig ya los valida contra
    # una expresion regular estricta; los valores (tabla y particion) si van
    # como parametros, nunca formateados en el texto.
    sql = f"""
        SELECT total_rows, total_logical_bytes, last_modified_time
        FROM `{config.project_id}.{config.dataset_id}.INFORMATION_SCHEMA.PARTITIONS`
        WHERE table_name = @tabla AND partition_id = @particion
    """
    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("tabla", "STRING", config.table_id),
            bigquery.ScalarQueryParameter("particion", "STRING", str(month)),
        ]
    )
    rows = list(client.query(sql, job_config=job_config, location=config.location).result())
    if not rows:
        return None
    row = rows[0]
    return {
        "filas": int(row["total_rows"]),
        "bytes": int(row["total_logical_bytes"]),
        "modificada": row["last_modified_time"],
    }


def verificar_carga(month: int, huella: dict | None, carga: dict) -> None:
    """
    Comprueba que la particion del mes es la que acaba de escribir una carga.

    huella es la salida de resumen_particion y carga la de load_to_bigquery.
    Falla (ValueError) si la particion no existe, si no tiene las filas que
    escribio la carga o si se modifico por ultima vez antes de que la carga
    empezara. Las dos horas vienen de BigQuery, asi que la comparacion no
    depende del reloj de quien la llama.

    Es independiente de Airflow a proposito: compararse con la hora de
    inicio de la corrida fallaria en falso cuando se limpia (Clear) una
    tarea, porque Airflow reinicia esa hora.
    """
    if huella is None:
        raise ValueError(f"La particion {month} no existe en la tabla de viajes.")
    if huella["filas"] != carga["filas"]:
        raise ValueError(
            f"La particion {month} tiene {huella['filas']} filas y la carga escribio {carga['filas']}."
        )
    if huella["modificada"] < carga["inicio_carga"]:
        raise ValueError(
            f"La particion {month} se modifico por ultima vez el {huella['modificada']}, "
            f"antes de que empezara la carga ({carga['inicio_carga']}): la carga no la reemplazo."
        )


def load_to_bigquery(
    df: pd.DataFrame,
    config: BigQueryConfig,
    source_month: int,
    client: bigquery.Client | None = None,
) -> dict:
    """
    Carga un mes a BigQuery reemplazando solo la particion de ese mes.

    Es idempotente: cargar el mismo mes dos veces deja la tabla igual que
    cargarlo una vez, y no toca los demas meses.

    Parameters
    ----------
    df:
        DataFrame ya limpio (salida de transform.clean_trips).
    config:
        Configuracion de proyecto, dataset y tabla destino.
    source_month:
        Mes del archivo de origen como entero AAAAMM (ej. 202602).
    client:
        Cliente de BigQuery ya creado. Desde la linea de comandos se omite
        y se crea uno con las credenciales del entorno; un orquestador como
        Airflow pasa el suyo, con las credenciales de su conexion.

    Returns
    -------
    {"filas", "inicio_carga"}: filas que escribio el job y hora en que
    empezo, ambas segun BigQuery. Sirven para verificar despues la
    particion (ver verificar_carga) sin depender del reloj local.
    """
    if df.empty:
        # WRITE_TRUNCATE con cero filas vaciaria el mes ya cargado.
        raise ValueError(f"No hay filas para cargar en el mes {source_month}.")

    # Se cargan exactamente las columnas de TABLE_SCHEMA. Una columna extra
    # (por ejemplo, una nueva en el CSV de Citi Bike) se descarta aqui; si no,
    # ALLOW_FIELD_ADDITION la agregaria a la tabla con un tipo adivinado.
    columns = [field.name for field in TABLE_SCHEMA if field.name != PARTITION_FIELD]
    missing = sorted(set(columns) - set(df.columns))
    if missing:
        raise ValueError(f"Al DataFrame le faltan columnas del esquema: {missing}.")
    df = df[columns]

    if client is None:
        client = bigquery.Client(project=config.project_id, location=config.location)

    ensure_dataset(client, config)
    ensure_table(client, config)

    job_config = bigquery.LoadJobConfig(
        schema=TABLE_SCHEMA,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        # Si TABLE_SCHEMA gana columnas nuevas, se agregan a la tabla
        # existente en vez de fallar. Los meses ya cargados las tendran en
        # NULL hasta que se recarguen.
        schema_update_options=[bigquery.SchemaUpdateOption.ALLOW_FIELD_ADDITION],
    )

    # El decorador "$AAAAMM" limita el WRITE_TRUNCATE a esa particion. Sin
    # el, se reemplazaria la tabla completa.
    job = client.load_table_from_dataframe(
        df.assign(**{PARTITION_FIELD: source_month}),
        f"{config.full_table_id}${source_month}",
        job_config=job_config,
    )
    job.result()  # Espera a que el job termine; lanza excepcion si fallo.

    # Ambos datos llegan del servidor con el job terminado. Si faltara uno,
    # se falla con un mensaje claro: la particion ya se cargo, pero no se
    # podria verificar.
    for dato in ("output_rows", "started"):
        if getattr(job, dato) is None:
            raise RuntimeError(f"BigQuery no reporto {dato} del job {job.job_id}; no se puede verificar la carga.")
    return {"filas": job.output_rows, "inicio_carga": job.started}
