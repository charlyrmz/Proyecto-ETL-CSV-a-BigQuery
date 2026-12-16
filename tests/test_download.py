"""Pruebas de citibike_etl.download, sin red: la descarga se simula y los ZIP se construyen aqui."""

import io
import zipfile
from collections import namedtuple
from urllib.error import HTTPError, URLError

import pytest

from citibike_etl import download
from citibike_etl.download import (
    DownloadError,
    ZipContentError,
    download_month,
    esta_publicado,
    extract_month,
    month_url,
)

# --- Descarga ---------------------------------------------------------------


class FakeResponse(io.BytesIO):
    """Imita la respuesta de urlopen: se usa con "with", trae headers y puede cortarse."""

    def __init__(self, body, headers, fail_after=None):
        super().__init__(body)
        self.headers = headers
        self.fail_after = fail_after

    def read(self, size=-1):
        if self.fail_after is None:
            return super().read(size)
        if self.tell() >= self.fail_after:
            raise TimeoutError("la conexion se corto")
        return super().read(self.fail_after - self.tell())


@pytest.fixture
def server(monkeypatch):
    """
    Simula el bucket. Se configura con:
    - body: lo que devuelve el GET;
    - head_length / get_length: Content-Length de cada peticion (por
      defecto, el tamano de body; None quita el header);
    - fail_after: bytes que se entregan antes de que se corte la conexion;
    - http_error: codigo HTTP con el que fallan las peticiones.
    """
    state = {"body": b"contenido del zip", "requests": [], "fail_after": None, "http_error": None}

    def fake_urlopen(request, timeout):
        method = request.get_method()
        state["requests"].append((method, request.full_url))
        if state["http_error"]:
            raise HTTPError(request.full_url, state["http_error"], "error", {}, None)
        key = "head_length" if method == "HEAD" else "get_length"
        length = state.get(key, len(state["body"]))
        headers = {} if length is None else {"Content-Length": str(length)}
        if method == "HEAD":
            return FakeResponse(b"", headers)
        return FakeResponse(state["body"], headers, state["fail_after"])

    monkeypatch.setattr(download, "urlopen", fake_urlopen)
    return state


def test_month_url_apunta_al_bucket_publico():
    assert month_url(202606) == "https://s3.amazonaws.com/tripdata/202606-citibike-tripdata.zip"


@pytest.mark.parametrize("month", [202313, 2026, 20260601])
def test_rechaza_meses_no_validos(month):
    with pytest.raises(ValueError, match="AAAAMM"):
        month_url(month)


def test_rechaza_meses_anteriores_a_2024():
    # Antes de 2024, Citi Bike publica un ZIP por ano, no por mes.
    with pytest.raises(ValueError, match="anual"):
        month_url(202312)


def test_descarga_a_la_carpeta_del_mes(tmp_path, server):
    path = download_month(202606, raw_dir=tmp_path)

    assert path == tmp_path / "202606" / "202606-citibike-tripdata.zip"
    assert path.read_bytes() == b"contenido del zip"
    assert not list(path.parent.glob("*.part"))


def test_no_vuelve_a_descargar_un_zip_completo(tmp_path, server):
    download_month(202606, raw_dir=tmp_path)
    server["requests"].clear()

    download_month(202606, raw_dir=tmp_path)

    assert server["requests"] == [("HEAD", month_url(202606))]


def test_vuelve_a_descargar_si_el_zip_local_esta_incompleto(tmp_path, server):
    folder = tmp_path / "202606"
    folder.mkdir()
    (folder / "202606-citibike-tripdata.zip").write_bytes(b"cortado")

    path = download_month(202606, raw_dir=tmp_path)

    assert path.read_bytes() == b"contenido del zip"


def test_descarga_cortada_falla_sin_dejar_el_zip(tmp_path, server):
    # El servidor anuncia 100 bytes pero entrega menos (lectura corta, sin error).
    server["head_length"] = server["get_length"] = 100

    with pytest.raises(DownloadError, match="100"):
        download_month(202606, raw_dir=tmp_path)

    folder = tmp_path / "202606"
    assert not (folder / "202606-citibike-tripdata.zip").exists()
    assert not list(folder.glob("*.part"))


def test_error_a_media_descarga_borra_el_part_y_conserva_el_zip_anterior(tmp_path, server):
    folder = tmp_path / "202606"
    folder.mkdir()
    (folder / "202606-citibike-tripdata.zip").write_bytes(b"viejo")
    server["fail_after"] = 5

    with pytest.raises(TimeoutError):
        download_month(202606, raw_dir=tmp_path)

    assert (folder / "202606-citibike-tripdata.zip").read_bytes() == b"viejo"
    assert not list(folder.glob("*.part"))


def test_falla_si_el_get_no_coincide_con_el_head(tmp_path, server):
    # El objeto cambio entre las dos peticiones (por ejemplo, se volvio a publicar).
    server["head_length"] = 100

    with pytest.raises(DownloadError, match="100"):
        download_month(202606, raw_dir=tmp_path)


def test_falla_con_mensaje_claro_sin_content_length(tmp_path, server):
    server["head_length"] = None

    with pytest.raises(DownloadError, match="Content-Length"):
        download_month(202606, raw_dir=tmp_path)


def test_mes_no_publicado_da_un_mensaje_claro(tmp_path, server):
    server["http_error"] = 404

    with pytest.raises(DownloadError, match="no esta publicado"):
        download_month(202612, raw_dir=tmp_path)


def test_otros_errores_http_se_propagan(tmp_path, server):
    server["http_error"] = 503

    with pytest.raises(HTTPError):
        download_month(202606, raw_dir=tmp_path)


# --- Publicacion del mes ----------------------------------------------------


def test_esta_publicado_hace_solo_un_head(server):
    assert esta_publicado(202606) is True
    assert server["requests"] == [("HEAD", month_url(202606))]


def test_mes_no_publicado_devuelve_false(server):
    server["http_error"] = 404

    assert esta_publicado(202612) is False


@pytest.mark.parametrize("code", [403, 500])
def test_esta_publicado_propaga_otros_errores_http(server, code):
    # Un S3 roto no debe confundirse con "aun no publicado".
    server["http_error"] = code

    with pytest.raises(HTTPError) as error:
        esta_publicado(202606)

    assert error.value.code == code


def test_esta_publicado_propaga_errores_de_red(monkeypatch):
    def sin_red(request, timeout):
        raise URLError("sin red")

    monkeypatch.setattr(download, "urlopen", sin_red)

    with pytest.raises(URLError):
        esta_publicado(202606)


@pytest.mark.parametrize("month", [202313, 202312])
def test_esta_publicado_valida_el_mes_antes_de_pedir(server, month):
    with pytest.raises(ValueError):
        esta_publicado(month)

    assert server["requests"] == []


# --- Extraccion -------------------------------------------------------------

Entry = namedtuple("Entry", "name body")


def _zip(folder, month, entries, compression=zipfile.ZIP_STORED):
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"{month}-citibike-tripdata.zip"
    with zipfile.ZipFile(path, "w", compression=compression) as archive:
        for entry in entries:
            archive.writestr(entry.name, entry.body)
    return path


def _csv(name, rows=1):
    return Entry(name, "ride_id\n" + "".join(f"R{i}\n" for i in range(rows)))


def test_extrae_los_csv_en_orden_de_numeracion(tmp_path):
    # En el ZIP real de junio las entradas vienen desordenadas (_6, _5, _4, _1...).
    zip_path = _zip(tmp_path, 202606, [_csv(f"202606-citibike-tripdata_{n}.csv") for n in (3, 1, 2)])

    paths = extract_month(zip_path, 202606)

    assert [p.name for p in paths] == [f"202606-citibike-tripdata_{n}.csv" for n in (1, 2, 3)]
    assert paths[0].read_text() == "ride_id\nR0\n"
    assert not list(tmp_path.glob("*.part"))


def test_extrae_el_formato_nuevo_comprimido(tmp_path):
    entries = [_csv(f"202610-citibike-tripdata-part{n}.csv", rows=50) for n in (1, 2)]
    zip_path = _zip(tmp_path, 202610, entries, compression=zipfile.ZIP_DEFLATED)

    paths = extract_month(zip_path, 202610)

    assert [p.name for p in paths] == ["202610-citibike-tripdata-part1.csv", "202610-citibike-tripdata-part2.csv"]
    assert paths[1].read_text() == entries[1].body


def test_extrae_un_mes_de_un_solo_archivo(tmp_path):
    zip_path = _zip(tmp_path, 202602, [_csv("202602-citibike-tripdata.csv")])
    assert [p.name for p in extract_month(zip_path, 202602)] == ["202602-citibike-tripdata.csv"]


@pytest.mark.parametrize(
    ("names", "message"),
    [
        (["202606-citibike-tripdata_1.csv", "LEEME.txt"], "LEEME.txt"),
        (["202606-citibike-tripdata_1.csv", "../202606-citibike-tripdata_2.csv"], r"\.\./"),
        (["__MACOSX/202606-citibike-tripdata_1.csv"], "__MACOSX"),
        (["202606-citibike-tripdata_1.csv", "202605-citibike-tripdata_2.csv"], "202605"),
        (["202606-citibike-tripdata_1.csv", "202606-citibike-tripdata-part2.csv"], "formatos"),
        (["202606-citibike-tripdata_1.csv", "202606-citibike-tripdata_3.csv"], "numeracion"),
        (["202606-citibike-tripdata_2.csv"], "numeracion"),
        ([], "vacio"),
    ],
)
def test_rechaza_zip_con_contenido_inesperado_sin_extraer(tmp_path, names, message):
    zip_path = _zip(tmp_path, 202606, [_csv(name) for name in names])

    with pytest.raises(ZipContentError, match=message):
        extract_month(zip_path, 202606)

    assert not list(tmp_path.rglob("*.csv"))


def test_rechaza_csv_del_mes_que_no_vienen_en_el_zip(tmp_path):
    # Restos de otra publicacion del mes: run_pipeline los mezclaria con los nuevos.
    zip_path = _zip(tmp_path, 202604, [_csv("202604-citibike-tripdata-part1.csv")])
    (tmp_path / "202604-citibike-tripdata_1.csv").write_text("viejo")

    with pytest.raises(ZipContentError, match="202604-citibike-tripdata_1.csv"):
        extract_month(zip_path, 202604)

    # No borra nada por su cuenta: eso lo decide quien corre el pipeline.
    assert (tmp_path / "202604-citibike-tripdata_1.csv").read_text() == "viejo"


def test_rechaza_si_no_cabe_en_el_disco(tmp_path, monkeypatch):
    zip_path = _zip(tmp_path, 202606, [_csv("202606-citibike-tripdata_1.csv", rows=100)])
    Usage = namedtuple("Usage", "total used free")
    monkeypatch.setattr(download.shutil, "disk_usage", lambda path: Usage(10**9, 10**9, 10))

    with pytest.raises(ZipContentError, match="espacio"):
        extract_month(zip_path, 202606)


def test_zip_danado_falla_y_no_deja_el_csv(tmp_path):
    zip_path = _zip(tmp_path, 202606, [_csv("202606-citibike-tripdata_1.csv", rows=100)])
    # Se altera un byte del contenido (sin compresion, el texto va tal cual).
    data = bytearray(zip_path.read_bytes())
    data[data.index(b"R50")] = ord("X")
    zip_path.write_bytes(bytes(data))

    with pytest.raises(zipfile.BadZipFile, match="CRC"):
        extract_month(zip_path, 202606)

    assert not list(tmp_path.glob("*.csv"))
    assert not list(tmp_path.glob("*.part"))
    # El ZIP se aparta como .bad: si no, la siguiente corrida lo daria por
    # bueno (tiene el tamano correcto) y fallaria igual para siempre.
    assert not zip_path.exists()
    assert zip_path.with_name(zip_path.name + ".bad").exists()


def test_rechaza_compresion_no_permitida(tmp_path):
    # Con BZIP2 o LZMA, zipfile descomprime cada bloque entero en memoria.
    zip_path = _zip(tmp_path, 202606, [_csv("202606-citibike-tripdata_1.csv")], compression=zipfile.ZIP_BZIP2)

    with pytest.raises(ZipContentError, match="compresion"):
        extract_month(zip_path, 202606)


def test_rechaza_digitos_que_no_son_ascii(tmp_path):
    # \d de Python acepta tambien digitos como "２" (ancho completo).
    zip_path = _zip(tmp_path, 202606, [_csv("２０２６06-citibike-tripdata_1.csv")])

    with pytest.raises(ZipContentError, match="inesperada"):
        extract_month(zip_path, 202606)


def test_volver_a_extraer_reemplaza_los_csv(tmp_path):
    zip_path = _zip(tmp_path, 202606, [_csv("202606-citibike-tripdata_1.csv")])
    extract_month(zip_path, 202606)
    (tmp_path / "202606-citibike-tripdata_1.csv").write_text("modificado")

    paths = extract_month(zip_path, 202606)

    assert paths[0].read_text() == "ride_id\nR0\n"
