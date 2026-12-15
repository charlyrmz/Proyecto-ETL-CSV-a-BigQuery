"""
Genera la infografia del README a partir de los datos cargados en BigQuery.

    python -m citibike_etl.infografia

Requiere el extra opcional: pip install -e ".[viz]". El pipeline no
depende de este modulo.

Esta separado en dos partes para poder probarlo sin BigQuery:

- obtener_datos: dos consultas (resumen y viajes por hora) -> DatosInfografia.
- dibujar: DatosInfografia -> PNG de 1080x1350 (formato vertical de LinkedIn).

Antes el script vivia fuera del repo y se perdio; por eso ahora esta
versionado junto al pipeline.
"""

from __future__ import annotations

import argparse
import calendar
import logging
import sys
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path

from google.cloud import bigquery

from citibike_etl.config import PROJECT_ROOT, SOURCE_TIMEZONE, BigQueryConfig

logger = logging.getLogger(__name__)

SALIDA_POR_DEFECTO = PROJECT_ROOT / "docs" / "img" / "infografia_linkedin.png"

# El almacenamiento del sandbox es de 10 GiB, asi que ninguna consulta
# legitima sobre la tabla puede recorrer mas que eso. Con seis meses, las
# dos consultas suman 1.55 GiB (medido con un dry run).
TOPE_BYTES_POR_CONSULTA = 10 * 2**30

MESES = [
    "enero", "febrero", "marzo", "abril", "mayo", "junio",
    "julio", "agosto", "septiembre", "octubre", "noviembre", "diciembre",
]

# Lienzo de 1080x1350 px: a 100 dpi, 10.8 x 13.5 pulgadas. Todo el diseno
# se escribe en pixeles medidos desde arriba (como en una pagina) y se
# convierte con _px().
ANCHO_PX, ALTO_PX, DPI = 1080, 1350, 100
MARGEN = 72

# Paleta oscura. Las dos series son los slots 1 (azul) y 2 (naranja) de la
# paleta categorica validada para superficie oscura (contraste y separacion
# para daltonismo); los textos usan tintas neutras, nunca el color de la serie.
FONDO = "#1a1a19"
TARJETA = "#232322"
BORDE = "#303030"
TINTA = "#efefef"
TINTA_2 = "#9c9c9c"
REJILLA = "#303030"
EJE = "#474747"
AZUL = "#338ced"
NARANJA = "#e76624"
FUENTES = ["Segoe UI", "DejaVu Sans"]  # DejaVu viene con matplotlib (CI en Linux)


@dataclass(frozen=True)
class DatosInfografia:
    """Lo que la infografia muestra; todo sale de la tabla de BigQuery."""

    primer_mes: int  # AAAAMM
    ultimo_mes: int
    laborable: list[float]  # 24 valores: promedio de viajes por dia a cada hora
    fin_de_semana: list[float]
    viajes: int
    pct_electrica: float  # 0 a 1
    mediana_minutos: float
    estaciones: int


# --- Consultas -------------------------------------------------------------


def _ultimo_dia(mes: int) -> date:
    anio, numero = divmod(mes, 100)
    return date(anio, numero, calendar.monthrange(anio, numero)[1])


def contar_dias(inicio: date, fin: date) -> tuple[int, int]:
    """Dias de lunes a viernes y de fin de semana entre dos fechas (inclusive)."""
    laborables = fin_de_semana = 0
    dia = inicio
    while dia <= fin:
        if dia.weekday() < 5:
            laborables += 1
        else:
            fin_de_semana += 1
        dia += timedelta(days=1)
    return laborables, fin_de_semana


def _meses_entre(primer_mes: int, ultimo_mes: int) -> int:
    """Cuantos meses hay de primer_mes a ultimo_mes, ambos incluidos (AAAAMM)."""
    (a1, m1), (a2, m2) = divmod(primer_mes, 100), divmod(ultimo_mes, 100)
    return (a2 - a1) * 12 + (m2 - m1) + 1


def _job_config(**kwargs) -> bigquery.QueryJobConfig:
    # Tope de bytes por consulta: si alguna recorriera mas de lo previsto,
    # BigQuery la rechaza antes de ejecutarla en vez de gastar la cuota.
    return bigquery.QueryJobConfig(maximum_bytes_billed=TOPE_BYTES_POR_CONSULTA, **kwargs)


def obtener_datos(client: bigquery.Client, config: BigQueryConfig) -> DatosInfografia:
    """
    Consulta la tabla completa: un resumen y los viajes por hora del dia.

    El promedio por dia supone que la tabla tiene todos los meses entre el
    primero y el ultimo: si falta alguno (una carga fallida, o una
    particion vieja suelta), los viajes se repartirian entre dias sin datos
    y los picos saldrian mas bajos. Por eso se verifica antes de graficar.

    El perfil por hora usa la hora de Nueva York y solo los viajes que
    empiezan dentro del rango de meses. Los dias de las orillas pueden
    quedar incompletos segun el formato de cada archivo (ver "El cambio de
    mes depende del formato" en el README):

    - si el primer mes es `_N` (asigna por fin), trae viajes que empezaron
      el mes anterior: el filtro los excluye;
    - si el ultimo mes es `_N`, faltan los viajes que empezaron su ultimo
      dia y terminaron el mes siguiente;
    - en un cambio de `_N` a `-partN` faltan los viajes que cruzan esa
      medianoche (no estan en ningun archivo).

    Son cientos de viajes frente a millones: no se corrigen.
    """
    tabla = f"`{config.full_table_id}`"
    resumen = next(iter(client.query(f"""
        SELECT
          MIN(source_month) AS primer_mes,
          MAX(source_month) AS ultimo_mes,
          COUNT(DISTINCT source_month) AS meses,
          COUNT(*) AS viajes,
          SAFE_DIVIDE(COUNTIF(rideable_type = 'electric_bike'), COUNT(*)) AS pct_electrica,
          APPROX_QUANTILES(trip_duration_minutes, 100)[OFFSET(50)] AS mediana_minutos,
          (SELECT COUNT(DISTINCT id) FROM (
             SELECT start_station_id AS id FROM {tabla}
             UNION ALL
             SELECT end_station_id FROM {tabla}
           ) WHERE id IS NOT NULL) AS estaciones
        FROM {tabla}
    """, job_config=_job_config()).result()))
    if not resumen.viajes:
        raise ValueError(f"La tabla {config.full_table_id} esta vacia: no hay nada que graficar.")
    esperados = _meses_entre(resumen.primer_mes, resumen.ultimo_mes)
    if resumen.meses != esperados:
        raise ValueError(
            f"La tabla {config.full_table_id} va de {resumen.primer_mes} a {resumen.ultimo_mes} "
            f"pero solo tiene {resumen.meses} de esos {esperados} meses: el promedio por dia "
            f"saldria mal. Carga los meses que faltan o borra las particiones sueltas."
        )

    inicio = date(resumen.primer_mes // 100, resumen.primer_mes % 100, 1)
    fin = _ultimo_dia(resumen.ultimo_mes)
    job_config = _job_config(query_parameters=[
        bigquery.ScalarQueryParameter("inicio", "DATE", inicio),
        bigquery.ScalarQueryParameter("fin", "DATE", fin),
    ])
    perfil = client.query(f"""
        SELECT
          EXTRACT(DAYOFWEEK FROM inicio_ny) IN (1, 7) AS fin_de_semana,
          EXTRACT(HOUR FROM inicio_ny) AS hora,
          COUNT(*) AS viajes
        FROM (
          SELECT DATETIME(started_at, '{SOURCE_TIMEZONE}') AS inicio_ny
          FROM {tabla}
        )
        WHERE DATE(inicio_ny) BETWEEN @inicio AND @fin
        GROUP BY fin_de_semana, hora
    """, job_config=job_config).result()

    # Se divide entre los dias del calendario, no entre los dias con viajes:
    # una hora sin viajes en algun dia cuenta como cero, no se ignora.
    dias_laborables, dias_fin = contar_dias(inicio, fin)
    laborable, fin_de_semana = [0.0] * 24, [0.0] * 24
    for fila in perfil:
        if fila.fin_de_semana:
            fin_de_semana[fila.hora] = fila.viajes / dias_fin
        else:
            laborable[fila.hora] = fila.viajes / dias_laborables

    return DatosInfografia(
        primer_mes=resumen.primer_mes,
        ultimo_mes=resumen.ultimo_mes,
        laborable=laborable,
        fin_de_semana=fin_de_semana,
        viajes=resumen.viajes,
        pct_electrica=resumen.pct_electrica,
        mediana_minutos=resumen.mediana_minutos,
        estaciones=resumen.estaciones,
    )


# --- Dibujo ------------------------------------------------------------------


def formato_viajes(viajes: int) -> str:
    return f"{viajes / 1e6:.1f} M"


def rango_de_meses(primer_mes: int, ultimo_mes: int) -> str:
    """202606, 202611 -> 'junio–noviembre 2026'."""
    (a1, m1), (a2, m2) = divmod(primer_mes, 100), divmod(ultimo_mes, 100)
    if (a1, m1) == (a2, m2):
        return f"{MESES[m1 - 1]} {a1}"
    if a1 == a2:
        return f"{MESES[m1 - 1]}–{MESES[m2 - 1]} {a1}"
    return f"{MESES[m1 - 1]} {a1}–{MESES[m2 - 1]} {a2}"


def picos(datos: DatosInfografia) -> list[tuple[str, int, float]]:
    """
    Los tres picos que se etiquetan: la manana y la tarde de lunes a
    viernes, y el pico del fin de semana. Devuelve (serie, hora, valor).
    """
    def pico(serie, desde, hasta):
        hora = max(range(desde, hasta), key=lambda h: serie[h])
        return hora, serie[hora]

    return [
        ("laborable", *pico(datos.laborable, 0, 12)),
        ("laborable", *pico(datos.laborable, 12, 24)),
        ("fin_de_semana", *pico(datos.fin_de_semana, 0, 24)),
    ]


def texto_alternativo(datos: DatosInfografia) -> str:
    """
    Texto alternativo (alt) para la imagen del README, con las mismas
    cifras que la imagen. Se imprime al generarla para pegarlo en el README
    y que el texto no se quede con datos viejos cuando la imagen cambie.
    """
    (_, h1, v1), (_, h2, v2), (_, h3, v3) = picos(datos)
    rango = rango_de_meses(datos.primer_mes, datos.ultimo_mes)
    return (
        f"Promedio de viajes de Citi Bike por día a cada hora, {rango}: "
        f"de lunes a viernes hay dos picos, {v1:,.0f} viajes a las {h1:02d}:00 "
        f"y {v2:,.0f} a las {h2:02d}:00; en fin de semana un solo pico de "
        f"{v3:,.0f} a las {h3:02d}:00. {formato_viajes(datos.viajes).replace(' M', ' millones')} "
        f"de viajes procesados, {datos.pct_electrica:.0%} en bici eléctrica, duración "
        f"mediana de {datos.mediana_minutos:.0f} minutos y {datos.estaciones:,} estaciones"
    )


def _px(x: float, y_desde_arriba: float) -> tuple[float, float]:
    """Pixeles (origen arriba a la izquierda) -> pulgadas (origen abajo)."""
    return x / DPI, (ALTO_PX - y_desde_arriba) / DPI


def dibujar(datos: DatosInfografia, salida: Path) -> Path:
    """Dibuja la infografia y la guarda como PNG de 1080x1350."""
    # Se usa Figure directamente, sin pyplot: no hay estado global ni
    # ventanas, y el modulo se puede llamar desde un servidor o desde Airflow.
    import matplotlib
    from matplotlib.figure import Figure
    from matplotlib.lines import Line2D
    from matplotlib.patches import FancyBboxPatch
    from matplotlib.ticker import FuncFormatter, MaxNLocator

    with matplotlib.rc_context({"font.family": FUENTES}):
        fig = Figure(figsize=(ANCHO_PX / DPI, ALTO_PX / DPI), dpi=DPI, facecolor=FONDO)
        pulgadas = fig.dpi_scale_trans

        def texto(x, y, s, **kw):
            fig.text(*_px(x, y), s, transform=pulgadas, **kw)

        def caja(x, y, ancho, alto, color=TARJETA):
            esquina = _px(x, y + alto)
            fig.add_artist(FancyBboxPatch(
                esquina, ancho / DPI, alto / DPI, transform=pulgadas,
                boxstyle="round,pad=0,rounding_size=0.12",
                facecolor=color, edgecolor=BORDE, linewidth=1,
            ))

        # Encabezado
        texto(MARGEN, 90, "PIPELINE ETL  ·  CITI BIKE  →  BIGQUERY",
              color=AZUL, fontsize=12.5, fontweight="bold", va="center")
        texto(MARGEN, 140, "¿A qué hora pedalea Nueva York?",
              color=TINTA, fontsize=34, fontweight="bold", va="center")
        texto(MARGEN, 196,
              f"Promedio de viajes por día a cada hora · "
              f"{rango_de_meses(datos.primer_mes, datos.ultimo_mes)} · hora de Nueva York",
              color=TINTA_2, fontsize=14.5, va="center")

        # Leyenda: dos series, cada una con su muestra de color y su nombre.
        x = MARGEN
        for color, nombre in ((AZUL, "Lunes a viernes"), (NARANJA, "Sábado y domingo")):
            fig.add_artist(Line2D(
                [x / DPI, (x + 28) / DPI], [_px(0, 240)[1]] * 2,
                transform=pulgadas, color=color, linewidth=3, solid_capstyle="round",
            ))
            texto(x + 38, 240, nombre, color=TINTA, fontsize=13, va="center")
            x += 230

        # Grafica
        izq, arriba, ancho, alto = MARGEN + 36, 280, ANCHO_PX - 2 * MARGEN - 36, 460
        ax = fig.add_axes((
            izq / ANCHO_PX, 1 - (arriba + alto) / ALTO_PX, ancho / ANCHO_PX, alto / ALTO_PX,
        ))
        ax.set_facecolor(FONDO)
        horas = list(range(24))
        for serie, color in ((datos.laborable, AZUL), (datos.fin_de_semana, NARANJA)):
            ax.plot(horas, serie, color=color, linewidth=2.6, solid_joinstyle="round", zorder=3)

        maximo = max(max(datos.laborable), max(datos.fin_de_semana))
        ax.set_ylim(0, maximo * 1.22)
        ax.set_xlim(-0.4, 23.4)
        ax.yaxis.set_major_locator(MaxNLocator(nbins=4, steps=[1, 2, 5, 10]))
        ax.yaxis.set_major_formatter(FuncFormatter(
            lambda v, _: "0" if v == 0 else f"{v / 1000:g}k"))
        ax.set_xticks([0, 6, 12, 18, 23], ["00:00", "06:00", "12:00", "18:00", "23:00"])
        ax.tick_params(colors=TINTA_2, labelsize=11, length=0, pad=8)
        ax.grid(axis="y", color=REJILLA, linewidth=1)
        ax.set_axisbelow(True)
        for lado in ("top", "right", "left"):
            ax.spines[lado].set_visible(False)
        ax.spines["bottom"].set_color(EJE)

        # Etiquetas directas solo en los picos (ver picos()).
        notas = ["entrada al trabajo", "salida del trabajo", "fin de semana"]
        separacion = maximo * 0.035
        for (serie, hora, valor), nota in zip(picos(datos), notas):
            color = AZUL if serie == "laborable" else NARANJA
            ax.plot(hora, valor, "o", markersize=8, color=color,
                    markeredgecolor=FONDO, markeredgewidth=2, zorder=4)
            ax.annotate(f"{hora:02d}:00 · {nota}", (hora, valor + separacion),
                        ha="center", va="bottom", color=TINTA_2, fontsize=11.5)
            ax.annotate(f"{valor:,.0f} viajes", (hora, valor + separacion * 3.1),
                        ha="center", va="bottom", color=TINTA, fontsize=14,
                        fontweight="bold")

        # Indicadores
        tarjetas = [
            (formato_viajes(datos.viajes), "viajes procesados"),
            (f"{datos.pct_electrica:.0%}", "en bici eléctrica"),
            (f"{datos.mediana_minutos:.0f} min", "duración mediana"),
            (f"{datos.estaciones:,}", "estaciones"),
        ]
        hueco = 18
        ancho_tarjeta = (ANCHO_PX - 2 * MARGEN - 3 * hueco) / 4
        for i, (valor, etiqueta) in enumerate(tarjetas):
            x = MARGEN + i * (ancho_tarjeta + hueco)
            caja(x, 800, ancho_tarjeta, 130)
            texto(x + 22, 852, valor, color=TINTA, fontsize=29, fontweight="bold", va="center")
            texto(x + 22, 897, etiqueta, color=TINTA_2, fontsize=13, va="center")

        # Como llegan los datos
        texto(MARGEN, 1004, "CÓMO LLEGAN LOS DATOS", color=TINTA_2, fontsize=12,
              fontweight="bold", va="center")
        etapas = [
            ("Extract", "ZIP mensual de Citi Bike", "lista del ZIP validada"),
            ("Transform", "pandas · limpieza", "hora NY → UTC"),
            ("Load", "BigQuery · partición por mes", "carga idempotente"),
        ]
        flecha = 70
        ancho_etapa = (ANCHO_PX - 2 * MARGEN - 2 * flecha) / 3
        for i, (nombre, linea1, linea2) in enumerate(etapas):
            x = MARGEN + i * (ancho_etapa + flecha)
            caja(x, 1036, ancho_etapa, 118)
            texto(x + 20, 1068, nombre, color=AZUL, fontsize=18, fontweight="bold", va="center")
            texto(x + 20, 1114, linea1, color=TINTA_2, fontsize=12.5, va="center")
            texto(x + 20, 1135, linea2, color=TINTA_2, fontsize=12.5, va="center")
            if i < 2:
                texto(x + ancho_etapa + flecha / 2, 1095, "⟶", color=TINTA_2,
                      fontsize=20, ha="center", va="center")

        texto(MARGEN, 1193, "Pruebas con pytest  ·  CI con GitHub Actions",
              color=TINTA_2, fontsize=13.5, va="center")

        # Pie
        fig.add_artist(Line2D(
            [MARGEN / DPI, (ANCHO_PX - MARGEN) / DPI], [_px(0, 1250)[1]] * 2,
            transform=pulgadas, color=BORDE, linewidth=1,
        ))
        texto(MARGEN, 1289, "github.com/charlyrmz/Proyecto-ETL-CSV-a-BigQuery",
              color=TINTA, fontsize=15, fontweight="bold", va="center")
        texto(ANCHO_PX - MARGEN, 1289, "Python · pandas · BigQuery",
              color=TINTA_2, fontsize=13, ha="right", va="center")

        salida = Path(salida)
        salida.parent.mkdir(parents=True, exist_ok=True)
        fig.savefig(salida, dpi=DPI, facecolor=FONDO)
    return salida


def main(argv: list[str] | None = None) -> None:
    from dotenv import load_dotenv

    load_dotenv()
    parser = argparse.ArgumentParser(description="Genera la infografia del README desde BigQuery")
    parser.add_argument("--salida", type=Path, default=SALIDA_POR_DEFECTO,
                        help=f"Ruta del PNG (por defecto {SALIDA_POR_DEFECTO.relative_to(PROJECT_ROOT)})")
    args = parser.parse_args(argv)

    config = BigQueryConfig.from_env()
    client = bigquery.Client(project=config.project_id, location=config.location)
    datos = obtener_datos(client, config)
    logger.info("Datos: %s", datos)
    salida = dibujar(datos, args.salida)
    logger.info("Infografia guardada en %s", salida)
    logger.info("Texto alternativo para el README:\n%s", texto_alternativo(datos))


if __name__ == "__main__":
    # Igual que pipeline.py: logging solo al correr como script, y un
    # error se registra con su traza y termina con codigo 1.
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
    try:
        main()
    except Exception:
        logger.exception("No se pudo generar la infografia")
        sys.exit(1)
