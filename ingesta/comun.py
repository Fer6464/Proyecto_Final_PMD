"""Rutas y utilidades compartidas por los scripts de ingesta."""
import csv
import datetime as dt
import unicodedata
from pathlib import Path

RAIZ = Path(__file__).resolve().parent.parent
DATOS = RAIZ / "data"
CRUDOS = DATOS / "raw"          # descargas pesadas, fuera de Git
ANIOS = range(2020, 2027)


def sin_tildes(texto):
    return "".join(c for c in unicodedata.normalize("NFD", texto) if unicodedata.category(c) != "Mn").upper()


def inicio_anio_epi(anio):
    """Domingo en que arranca la semana epidemiológica 1 (la que contiene el 4 de enero)."""
    cuatro = dt.date(anio, 1, 4)
    return cuatro - dt.timedelta(days=(cuatro.weekday() + 1) % 7)


def semana_epi(fecha):
    """(año, semana) epidemiológicos de una fecha. Semanas de domingo a sábado."""
    anio = fecha.year + 1
    while fecha < inicio_anio_epi(anio):
        anio -= 1
    return anio, (fecha - inicio_anio_epi(anio)).days // 7 + 1


def fin_semana(anio, semana):
    return inicio_anio_epi(anio) + dt.timedelta(days=7 * semana - 1)


def leer_csv(ruta):
    with open(ruta, encoding="utf-8") as f:
        return list(csv.DictReader(f))


def escribir_csv(ruta, filas):
    ruta.parent.mkdir(parents=True, exist_ok=True)
    with open(ruta, "w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(filas[0]))
        w.writeheader()
        w.writerows(filas)
    print(f"{ruta.relative_to(RAIZ)}: {len(filas)} filas")
