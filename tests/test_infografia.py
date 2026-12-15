"""Pruebas de citibike_etl.infografia (sin BigQuery: el cliente se simula).

Solo la prueba que dibuja necesita matplotlib (extra [viz]); las demas
corren con la instalacion base.
"""

from datetime import date
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from citibike_etl.config import BigQueryConfig
from citibike_etl.infografia import (
    TOPE_BYTES_POR_CONSULTA,
    DatosInfografia,
    contar_dias,
    dibujar,
    formato_viajes,
    obtener_datos,
    picos,
    rango_de_meses,
    texto_alternativo,
)

CONFIG = BigQueryConfig(project_id="proyecto", dataset_id="citibike", table_id="trips")


def _datos(**cambios):
    base = dict(
        primer_mes=202606,
        ultimo_mes=202611,
        laborable=[1000 + 500 * h for h in range(24)],
        fin_de_semana=[800 + 300 * h for h in range(24)],
        viajes=29_424_779,
        pct_electrica=0.73,
        mediana_minutos=9.4,
        estaciones=2_515,
    )
    base.update(cambios)
    return DatosInfografia(**base)


def _resumen(**cambios):
    base = dict(
        primer_mes=202606, ultimo_mes=202606, meses=1, viajes=900, pct_electrica=0.7,
        mediana_minutos=9.0, estaciones=10,
    )
    base.update(cambios)
    return SimpleNamespace(**base)


def _cliente(resumen, perfil=()):
    """Cliente simulado: la primera consulta devuelve el resumen y la segunda el perfil."""
    client = MagicMock()
    client.query.side_effect = [
        MagicMock(result=MagicMock(return_value=[resumen])),
        MagicMock(result=MagicMock(return_value=list(perfil))),
    ]
    return client


def _consultas(client):
    """(sql, job_config) de cada llamada a client.query."""
    return [(c.args[0], c.kwargs["job_config"]) for c in client.query.call_args_list]


def test_formato_viajes():
    assert formato_viajes(29_424_779) == "29.4 M"
    assert formato_viajes(1_219_444) == "1.2 M"


def test_rango_de_meses_mismo_anio_y_entre_anios():
    assert rango_de_meses(202606, 202611) == "junio–noviembre 2026"
    assert rango_de_meses(202512, 202605) == "diciembre 2025–mayo 2026"
    assert rango_de_meses(202602, 202602) == "febrero 2026"


def test_contar_dias_separa_laborables_y_fin_de_semana():
    # Junio a noviembre de 2026: 183 dias, 131 de lunes a viernes.
    assert contar_dias(date(2026, 6, 1), date(2026, 11, 30)) == (131, 52)


def test_obtener_datos_promedia_por_dia_y_rellena_horas_sin_viajes():
    # Junio de 2026 tiene 22 dias de lunes a viernes y 8 de fin de semana.
    perfil = [
        SimpleNamespace(fin_de_semana=False, hora=8, viajes=2200),
        SimpleNamespace(fin_de_semana=True, hora=14, viajes=800),
    ]

    datos = obtener_datos(_cliente(_resumen(), perfil), CONFIG)

    assert datos.laborable[8] == 100
    assert datos.fin_de_semana[14] == 100
    assert len(datos.laborable) == len(datos.fin_de_semana) == 24
    assert datos.laborable[3] == 0
    assert (datos.primer_mes, datos.ultimo_mes, datos.estaciones) == (202606, 202606, 10)


def test_obtener_datos_arma_el_sql_esperado():
    client = _cliente(_resumen(primer_mes=202606, ultimo_mes=202611, meses=6))

    obtener_datos(client, CONFIG)

    (sql_resumen, _), (sql_perfil, job_perfil) = _consultas(client)
    assert "`proyecto.citibike.trips`" in sql_resumen
    assert "COUNT(DISTINCT source_month)" in sql_resumen
    assert "`proyecto.citibike.trips`" in sql_perfil
    # DAYOFWEEK de BigQuery: 1 = domingo, 7 = sabado.
    assert "EXTRACT(DAYOFWEEK FROM inicio_ny) IN (1, 7)" in sql_perfil
    assert "DATETIME(started_at, 'America/New_York')" in sql_perfil
    assert "WHERE DATE(inicio_ny) BETWEEN @inicio AND @fin" in sql_perfil
    valores = {p.name: p.value for p in job_perfil.query_parameters}
    assert valores == {"inicio": date(2026, 6, 1), "fin": date(2026, 11, 30)}


def test_obtener_datos_pone_tope_de_bytes_a_cada_consulta():
    client = _cliente(_resumen())

    obtener_datos(client, CONFIG)

    topes = [job.maximum_bytes_billed for _, job in _consultas(client)]
    assert topes == [TOPE_BYTES_POR_CONSULTA, TOPE_BYTES_POR_CONSULTA]


def test_obtener_datos_rango_que_cruza_el_anio():
    client = _cliente(_resumen(primer_mes=202512, ultimo_mes=202601, meses=2))

    obtener_datos(client, CONFIG)

    _, (_, job_perfil) = _consultas(client)
    valores = {p.name: p.value for p in job_perfil.query_parameters}
    assert valores == {"inicio": date(2025, 12, 1), "fin": date(2026, 1, 31)}


def test_obtener_datos_falla_si_falta_un_mes_del_rango():
    # Febrero suelto junto a junio-noviembre: 7 meses de un rango de 10.
    client = _cliente(_resumen(primer_mes=202602, ultimo_mes=202611, meses=7))

    with pytest.raises(ValueError, match="7 de esos 10 meses"):
        obtener_datos(client, CONFIG)
    assert client.query.call_count == 1


def test_obtener_datos_falla_si_la_tabla_esta_vacia():
    resumen = _resumen(primer_mes=None, ultimo_mes=None, meses=0, viajes=0,
                       pct_electrica=None, mediana_minutos=None, estaciones=0)

    with pytest.raises(ValueError, match="vacia"):
        obtener_datos(_cliente(resumen), CONFIG)


def test_picos_y_texto_alternativo():
    laborable = [0.0] * 24
    laborable[8], laborable[17] = 12_423, 16_272
    fin_de_semana = [0.0] * 24
    fin_de_semana[14] = 11_370
    datos = _datos(laborable=laborable, fin_de_semana=fin_de_semana)

    assert picos(datos) == [
        ("laborable", 8, 12_423), ("laborable", 17, 16_272), ("fin_de_semana", 14, 11_370),
    ]
    alt = texto_alternativo(datos)
    assert "junio–noviembre 2026" in alt
    assert "12,423 viajes a las 08:00 y 16,272 a las 17:00" in alt
    assert "11,370 a las 14:00" in alt
    assert "29.4 millones de viajes procesados, 73% en bici eléctrica" in alt
    assert "9 minutos y 2,515 estaciones" in alt


def test_dibujar_genera_un_png_de_1080x1350(tmp_path):
    pytest.importorskip("matplotlib")
    from matplotlib.image import imread

    salida = dibujar(_datos(), tmp_path / "sub" / "infografia.png")

    assert salida.exists()
    alto, ancho = imread(salida).shape[:2]
    assert (ancho, alto) == (1080, 1350)
