"""data/satelite.csv: % del área de cada provincia con agua estancada (Sentinel-1, VH).

Necesita una cuenta de Google Earth Engine (gratuita para uso académico):
    pip install earthengine-api
    earthengine authenticate
    python satelite_gee.py --proyecto TU-PROYECTO-DE-GOOGLE-CLOUD

Método (práctica recomendada de UN-SPIDER, adaptada a semanas):
agua = retrodispersión VH suavizada < -22 dB, en pendiente < 5 grados, descontando el
agua permanente (ríos, mar, lagos) del JRC Global Surface Water.
"""
import argparse
import datetime as dt
import json
from concurrent.futures import ThreadPoolExecutor, as_completed

import ee

from comun import DATOS, escribir_csv, fin_semana, inicio_anio_epi, leer_csv

UMBRAL_DB = -22
ESCALA_M = 100


def consultar(anio, semana, provincias):
    fin = fin_semana(anio, semana) + dt.timedelta(days=1)
    s1 = (ee.ImageCollection("COPERNICUS/S1_GRD")
          .filterBounds(provincias)
          # 12 días: dos revisitas, para cubrir todo el país
          .filterDate(str(fin - dt.timedelta(days=12)), str(fin))
          .filter(ee.Filter.eq("instrumentMode", "IW"))
          .filter(ee.Filter.listContains("transmitterReceiverPolarisation", "VH"))
          .select("VH"))
    vh = s1.median().focalMedian(50, "circle", "meters")
    pendiente = ee.Terrain.slope(ee.Image("USGS/SRTMGL1_003"))
    permanente = ee.Image("JRC/GSW1_4/GlobalSurfaceWater").select("seasonality").unmask(0).gte(10)
    agua = vh.lt(UMBRAL_DB).And(pendiente.lt(5)).And(permanente.Not()).unmask(0, False)
    # píxeles sin imagen no cuentan como secos
    agua = agua.updateMask(vh.mask()).rename("agua")
    return agua.reduceRegions(collection=provincias, reducer=ee.Reducer.mean(),
                              scale=ESCALA_M, tileScale=4).select(["provincia_cod", "mean"], None, False)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--proyecto", required=True)
    ap.add_argument("--desde", type=int, default=2020)
    args = ap.parse_args()
    ee.Initialize(project=args.proyecto)

    geo = json.loads((DATOS / "provincias.geojson").read_text(encoding="utf-8"))
    provincias = ee.FeatureCollection([ee.Feature(ee.Geometry(f["geometry"]), f["properties"])
                                       for f in geo["features"]])
    salida = DATOS / "satelite.csv"
    filas = leer_csv(salida) if salida.exists() else []
    hechas = {(int(f["anio"]), int(f["semana_epi"])) for f in filas}

    hoy = dt.date.today()
    pendientes = []
    for anio in range(args.desde, hoy.year + 1):
        semanas = (inicio_anio_epi(anio + 1) - inicio_anio_epi(anio)).days // 7
        pendientes += [(anio, s) for s in range(1, semanas + 1)
                       if (anio, s) not in hechas and fin_semana(anio, s) < hoy]
    print(f"{len(pendientes)} semanas por consultar", flush=True)

    def semana_completa(clave):
        anio, semana = clave
        nuevas = []
        for f in consultar(anio, semana, provincias).getInfo()["features"]:
            p = f["properties"]
            media = p.get("mean")
            nuevas.append({"provincia_cod": p["provincia_cod"], "anio": anio, "semana_epi": semana,
                           "pct_agua": "" if media is None else round(media * 100, 4)})
        return nuevas

    with ThreadPoolExecutor(6) as pool:
        for futuro in as_completed([pool.submit(semana_completa, c) for c in pendientes]):
            try:
                filas += futuro.result()
            except ee.EEException as e:  # se reintenta al volver a ejecutar
                print("FALLO:", e, flush=True)
                continue
            filas.sort(key=lambda f: (int(f["anio"]), int(f["semana_epi"]), f["provincia_cod"]))
            escribir_csv(salida, filas)  # se guarda cada semana: si se corta, se retoma


if __name__ == "__main__":
    main()
