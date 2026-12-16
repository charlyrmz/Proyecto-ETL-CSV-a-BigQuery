"""
Descarga y descompresion del ZIP mensual de Citi Bike.

Es el paso previo a extract.py para que el pipeline pueda correr cada mes
sin intervencion: baja el ZIP del bucket publico, lo valida y deja sus CSV
en data/raw/AAAAMM/.

La lista de archivos del ZIP es la autoridad: lo que se procesa es lo que
el ZIP dice que trae, no lo que haya en la carpeta. Asi un ZIP con
entradas inesperadas, o una carpeta con restos de otra publicacion del
mes, detienen el pipeline antes de cargar algo incompleto o repetido.

Solo usa la biblioteca estandar (urllib, zipfile), sin dependencias nuevas.
"""

from __future__ import annotations

import logging
import shutil
import zipfile
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from citibike_etl.config import RAW_DATA_DIR
from citibike_etl.extract import MONTHLY_FILE_PATTERN, file_name_format

logger = logging.getLogger(__name__)

BASE_URL = "https://s3.amazonaws.com/tripdata/"

# Antes de 2024 el bucket solo tiene un ZIP por ano (2023-citibike-tripdata.zip,
# con otra estructura por dentro), no uno por mes.
FIRST_MONTHLY_ZIP = 202401

# Tamano de cada bloque al copiar: suficiente para no hacer millones de
# lecturas chicas, sin tener el archivo completo en memoria.
CHUNK_SIZE = 1024 * 1024

# Espacio que se deja libre en disco despues de extraer.
FREE_SPACE_MARGIN = 1024**3

TIMEOUT_SECONDS = 60

# Compresiones permitidas dentro del ZIP: sin compresion (casi todos los
# meses) y deflate (202604, 202610, 202611). Con BZIP2 o LZMA, zipfile
# descomprime cada bloque entero en memoria antes de recortarlo al tamano
# declarado: un ZIP malicioso podria agotar la RAM.
ALLOWED_COMPRESSION = {zipfile.ZIP_STORED, zipfile.ZIP_DEFLATED}


class DownloadError(Exception):
    """La descarga no llego completa."""


class ZipContentError(Exception):
    """El ZIP no trae exactamente los CSV esperados de su mes."""


def _check_month(month: int) -> None:
    year, month_number = divmod(month, 100)
    if not (1000 <= year <= 9999 and 1 <= month_number <= 12):
        raise ValueError(f"Mes no valido: {month}. Se espera un entero AAAAMM, por ejemplo 202606.")
    if month < FIRST_MONTHLY_ZIP:
        raise ValueError(
            f"No hay ZIP mensual para {month}: antes de {FIRST_MONTHLY_ZIP // 100} Citi Bike "
            "publica un solo ZIP anual."
        )


def month_url(month: int) -> str:
    """URL del ZIP de un mes (entero AAAAMM) en el bucket publico de Citi Bike."""
    _check_month(month)
    return f"{BASE_URL}{month}-citibike-tripdata.zip"


def _remote_size(url: str) -> int:
    try:
        with urlopen(Request(url, method="HEAD"), timeout=TIMEOUT_SECONDS) as response:
            length = response.headers.get("Content-Length")
    except HTTPError as error:
        if error.code == 404:
            raise DownloadError(f"El mes no esta publicado en el bucket: {url}") from error
        raise
    if length is None:
        raise DownloadError(f"El servidor no indico el tamano (Content-Length) de {url}.")
    return int(length)


def esta_publicado(month: int) -> bool:
    """
    Indica si Citi Bike ya publico el ZIP de un mes (entero AAAAMM).

    Lo usa un sensor de Airflow para esperar la publicacion. Solo un 404
    significa "todavia no esta publicado" y devuelve False. Cualquier otro
    fallo (HTTPError 403 o 500, URLError, TimeoutError) se propaga sin
    cambios: un S3 o una red rotos deben fallar a la vista y que Airflow
    los reintente, no confundirse con "aun no publicado"; si no, el sensor
    esperaria semanas en silencio.

    El mes se valida antes de cualquier peticion (ValueError si no es valido).
    """
    url = month_url(month)
    try:
        with urlopen(Request(url, method="HEAD"), timeout=TIMEOUT_SECONDS):
            return True
    except HTTPError as error:
        if error.code == 404:
            logger.info("El mes %s todavia no esta publicado en el bucket", month)
            return False
        raise


def download_month(month: int, raw_dir: Path = RAW_DATA_DIR) -> Path:
    """
    Descarga el ZIP de un mes a raw_dir/AAAAMM/ y devuelve su ruta.

    - Se escribe primero en un archivo .part y se renombra al terminar: una
      descarga cortada nunca queda con el nombre de un ZIP completo.
    - Los bytes recibidos se comparan con el Content-Length del servidor.
      El ETag de S3 no sirve para esto: en archivos subidos por partes no
      es el MD5 del contenido.
    - Si el ZIP ya existe con el tamano que anuncia el servidor, no se
      vuelve a descargar (un mes de verano pesa ~1 GB). Un ZIP con el
      tamano correcto pero danado lo detecta extract_month por CRC y lo
      aparta como .bad, asi que la siguiente corrida lo descarga de nuevo.
    """
    url = month_url(month)
    folder = Path(raw_dir) / str(month)
    folder.mkdir(parents=True, exist_ok=True)
    target = folder / f"{month}-citibike-tripdata.zip"

    expected = _remote_size(url)
    if target.exists() and target.stat().st_size == expected:
        logger.info("%s ya esta descargado (%s bytes)", target.name, expected)
        return target

    partial = target.with_name(target.name + ".part")
    logger.info("Descargando %s (%.0f MB)", url, expected / 2**20)
    try:
        with urlopen(Request(url), timeout=TIMEOUT_SECONDS) as response, partial.open("wb") as file:
            shutil.copyfileobj(response, file, CHUNK_SIZE)
        received = partial.stat().st_size
        if received != expected:
            raise DownloadError(f"Descarga incompleta de {url}: llegaron {received} de {expected} bytes.")
        partial.replace(target)
    finally:
        partial.unlink(missing_ok=True)
    return target


def _part_number(name: str) -> int:
    match = MONTHLY_FILE_PATTERN.fullmatch(name)
    digits = "".join(ch for ch in (match["part"] or "") if ch.isdigit())
    return int(digits) if digits else 0


def _validate_entries(infos: list[zipfile.ZipInfo], month: int) -> list[zipfile.ZipInfo]:
    """
    Comprueba que el ZIP traiga solo los CSV de su mes, completos, y los
    devuelve ordenados por numero de parte.

    Un nombre con carpeta ("__MACOSX/...", "../...") no coincide con el
    patron, asi que nunca se escribe fuera de la carpeta del mes.
    """
    if not infos:
        raise ZipContentError(f"El ZIP de {month} esta vacio.")

    formats = set()
    for info in infos:
        match = MONTHLY_FILE_PATTERN.fullmatch(info.filename)
        if match is None or info.is_dir():
            raise ZipContentError(f"Entrada inesperada en el ZIP de {month}: {info.filename}")
        if info.compress_type not in ALLOWED_COMPRESSION:
            raise ZipContentError(
                f"{info.filename} usa una compresion no permitida (tipo {info.compress_type})."
            )
        if int(match["year"] + match["month"]) != month:
            raise ZipContentError(f"El ZIP de {month} trae un archivo de otro mes: {info.filename}")
        formats.add(file_name_format(match))
    if len(formats) > 1:
        raise ZipContentError(f"El ZIP de {month} mezcla formatos de nombre: {sorted(formats)}.")

    ordered = sorted(infos, key=lambda info: _part_number(info.filename))
    numbers = [_part_number(info.filename) for info in ordered]
    expected = [0] if formats == {""} else list(range(1, len(ordered) + 1))
    if numbers != expected:
        raise ZipContentError(
            f"La numeracion de los CSV del ZIP de {month} no es continua: {numbers}. "
            "Falta o sobra alguna parte."
        )
    return ordered


def extract_month(zip_path: Path, month: int) -> list[Path]:
    """
    Extrae los CSV del ZIP de un mes en su misma carpeta y devuelve sus
    rutas, ordenadas por numero de parte.

    Antes de escribir nada valida el contenido (ver _validate_entries), que
    no haya en la carpeta CSV del mes ajenos al ZIP y que quepa en el disco.
    zipfile verifica el CRC de cada archivo al leerlo; cada CSV se escribe
    primero como .part y se renombra al terminar. Si el CRC no coincide, el
    ZIP se renombra a .bad: con el tamano correcto, download_month lo daria
    por bueno y cada reintento fallaria igual.
    """
    zip_path = Path(zip_path)
    try:
        return _extract(zip_path, month)
    except zipfile.BadZipFile:
        bad = zip_path.with_name(zip_path.name + ".bad")
        zip_path.replace(bad)
        logger.error("ZIP danado, apartado como %s; la siguiente corrida lo descarga de nuevo", bad.name)
        raise


def _extract(zip_path: Path, month: int) -> list[Path]:
    folder = zip_path.parent
    with zipfile.ZipFile(zip_path) as archive:
        infos = _validate_entries(archive.infolist(), month)
        names = {info.filename for info in infos}

        # Restos de otra publicacion del mes (por ejemplo _1.csv junto a
        # -part1.csv) se mezclarian con estos. No se borran solos: borrar
        # datos lo decide quien corre el pipeline.
        strangers = sorted(
            path.name
            for path in folder.glob(f"{month}-citibike-tripdata*.csv")
            if path.name not in names
        )
        if strangers:
            raise ZipContentError(
                f"En {folder} hay CSV de {month} que no vienen en el ZIP: {strangers}. "
                "Borralos o muevelos antes de continuar."
            )

        needed = sum(info.file_size for info in infos)
        free = shutil.disk_usage(folder).free
        if needed > free - FREE_SPACE_MARGIN:
            raise ZipContentError(
                f"No hay espacio para extraer {month}: se necesitan {needed / 2**30:.1f} GB "
                f"y hay {free / 2**30:.1f} GB libres."
            )

        paths = []
        for info in infos:
            target = folder / info.filename
            partial = target.with_name(target.name + ".part")
            try:
                with archive.open(info) as source, partial.open("wb") as file:
                    shutil.copyfileobj(source, file, CHUNK_SIZE)
                written = partial.stat().st_size
                if written != info.file_size:
                    raise ZipContentError(
                        f"{info.filename}: se escribieron {written} de {info.file_size} bytes."
                    )
                partial.replace(target)
            finally:
                partial.unlink(missing_ok=True)
            paths.append(target)

    logger.info("Extraidos %s CSV de %s (%.0f MB)", len(paths), zip_path.name, needed / 2**20)
    return paths
