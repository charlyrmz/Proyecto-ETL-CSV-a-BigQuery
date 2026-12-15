"""
Configuracion central del pipeline.

Aqui se concentran rutas, nombres y parametros que pueden cambiar segun
el entorno (tu maquina, otra maquina, GitHub Actions, etc). La idea es
que ningun otro modulo tenga rutas absolutas escritas a mano.
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from pathlib import Path

# Raiz del proyecto, calculada de forma relativa a este archivo.
# Esto evita rutas absolutas como "/home/charly/proyecto/..." que solo
# funcionan en una maquina especifica.
PROJECT_ROOT = Path(__file__).resolve().parents[2]

RAW_DATA_DIR = PROJECT_ROOT / "data" / "raw"
PROCESSED_DATA_DIR = PROJECT_ROOT / "data" / "processed"

# Columnas esperadas en el CSV de Citi Bike (esquema vigente desde febrero de 2021).
# Si Citi Bike cambia su esquema en el futuro, este es el unico lugar
# que se necesita actualizar.
EXPECTED_RAW_COLUMNS = [
    "ride_id",
    "rideable_type",
    "started_at",
    "ended_at",
    "start_station_name",
    "start_station_id",
    "end_station_name",
    "end_station_id",
    "start_lat",
    "start_lng",
    "end_lat",
    "end_lng",
    "member_casual",
]

# Zona horaria en la que Citi Bike publica started_at / ended_at. El CSV
# trae la hora local de Nueva York SIN indicar zona; transform.py la
# interpreta con esta zona y la convierte a UTC antes de cargar.
SOURCE_TIMEZONE = "America/New_York"

VALID_RIDEABLE_TYPES ={"classic_bike", "electric_bike", "docked_bike"}

# Caracteres validos en IDs de proyecto, dataset y tabla de BigQuery (':'
# aparece en proyectos con dominio, como "empresa.com:proyecto").
_ID_VALIDO = re.compile(r"[A-Za-z0-9_.:-]+")
VALID_MEMBER_TYPES = {"member", "casual"}


@dataclass(frozen=True)
class BigQueryConfig:
    """Parametros de conexion a BigQuery, leidos de variables de entorno."""

    project_id: str
    dataset_id: str
    table_id: str
    # Region donde vive el dataset. "US" es multi-region y es donde estan
    # los datasets publicos de Citi Bike. No se puede cambiar despues de
    # crear el dataset, por eso conviene fijarla explicitamente.
    location: str = "US"

    def __post_init__(self) -> None:
        # Los IDs se escriben dentro de SQL entre backticks (infografia.py):
        # un valor con un backtick, espacio o punto y coma podria inyectar
        # SQL. Solo se aceptan los caracteres que usan los IDs reales.
        for campo in ("project_id", "dataset_id", "table_id"):
            valor = getattr(self, campo)
            if not _ID_VALIDO.fullmatch(valor):
                raise ValueError(
                    f"{campo} invalido: {valor!r}. Solo se permiten letras, numeros, "
                    f"'_', '-', '.' y ':'."
                )

    @property
    def full_dataset_id(self) -> str:
        return f"{self.project_id}.{self.dataset_id}"

    @property
    def full_table_id(self) -> str:
        return f"{self.project_id}.{self.dataset_id}.{self.table_id}"

    @classmethod
    def from_env(cls) -> "BigQueryConfig":
        """
        Construye la configuracion leyendo variables de entorno.

        Lanza un error claro si falta alguna, en vez de fallar mas
        adelante con un mensaje confuso de la API de Google.
        """
        project_id = os.environ.get("GCP_PROJECT_ID")
        dataset_id = os.environ.get("BQ_DATASET_ID", "citibike")
        table_id = os.environ.get("BQ_TABLE_ID", "trips")
        location = os.environ.get("BQ_LOCATION", "US")

        if not project_id:
            raise EnvironmentError(
                "Falta la variable de entorno GCP_PROJECT_ID. "
                "Revisa tu archivo .env o exporta la variable antes de correr el pipeline."
            )

        return cls(
            project_id=project_id,
            dataset_id=dataset_id,
            table_id=table_id,
            location=location,
        )
