"""
Etapa de carga (Load) del pipeline ETL.

Usa el cliente oficial google-cloud-bigquery y su metodo
load_table_from_dataframe. No usamos pandas.to_gbq ni pandas-gbq aqui:
ese envoltorio esta pensado mas para analisis exploratorio que para
cargas de pipelines, y el cliente oficial nos da control explicito
sobre el schema y el write_disposition.

Nota para quien revise este codigo: ninguna funcion de este modulo se
ejecuta en los tests automaticos (no queremos que un pipeline de CI
intente conectarse a una cuenta real de Google Cloud). Los tests cubren
extract.py y transform.py, que es donde vive la logica de negocio.
"""

from __future__ import annotations

import pandas as pd
from google.cloud import bigquery

from citibike_etl.config import BigQueryConfig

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


def load_to_bigquery(
    df: pd.DataFrame,
    config: BigQueryConfig,
    write_disposition: str = "WRITE_TRUNCATE",
) -> None:
    """
    Carga un DataFrame limpio a BigQuery.

    Parameters
    ----------
    df:
        DataFrame ya limpio (salida de transform.clean_trips).
    config:
        Configuracion de proyecto, dataset y tabla destino.
    write_disposition:
        "WRITE_TRUNCATE" reemplaza la tabla por completo (util mientras
        aprendes y corres el pipeline varias veces con el mismo mes).
        "WRITE_APPEND" agrega filas nuevas sin borrar las existentes,
        que sera el modo correcto cuando carguemos varios meses.
    """
    client = bigquery.Client(project=config.project_id, location=config.location)

    ensure_dataset(client, config)

    job_config = bigquery.LoadJobConfig(
        schema=TABLE_SCHEMA,
        write_disposition=write_disposition,
    )

    job = client.load_table_from_dataframe(
        df,
        config.full_table_id,
        job_config=job_config,
    )
    job.result()  # Espera a que el job termine; lanza excepcion si fallo.
