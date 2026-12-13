"""data/clima.csv: lluvia (CHIRPS) y temperatura/humedad (Open-Meteo ERA5) por provincia y semana.

CHIRPS se pide a ClimateSERV (SERVIR/NASA), que devuelve el promedio diario sobre el polígono
de la provincia. Las respuestas quedan en data/raw/clima y no se vuelven a pedir.
"""
import datetime as dt
import json
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor

import requests
from shapely.geometry import mapping, shape

from comun import CRUDOS, DATOS, escribir_csv, fin_semana, leer_csv, semana_epi

INICIO, FIN = dt.date(2019, 12, 29), dt.date(2026, 11, 28)  # SE 1/2020 a SE 47/2026
CLIMATESERV = "https://climateserv.servirglobal.net/api/"


def cache(nombre, pedir):
    ruta = CRUDOS / "clima" / nombre
    if ruta.exists():
        return json.loads(ruta.read_text())
    datos = pedir()
    ruta.parent.mkdir(parents=True, exist_ok=True)
    ruta.write_text(json.dumps(datos))
    return datos


def chirps(cod, geometria):
    """{fecha: mm} promedio de la provincia."""
    def pedir(desde, hasta):
        geo = mapping(shape(geometria).simplify(0.03))
        r = requests.post(CLIMATESERV + "submitDataRequest/", timeout=120, data={
            "datatype": 0, "intervaltype": 0, "operationtype": 5, "isZip_CurrentDataType": "false",
            "begintime": desde.strftime("%m/%d/%Y"), "endtime": hasta.strftime("%m/%d/%Y"),
            "geometry": json.dumps(geo)})
        r.raise_for_status()
        pedido = r.json()[0]
        limite = time.time() + 900
        while time.time() < limite:
            avance = requests.get(CLIMATESERV + "getDataRequestProgress/", params={"id": pedido}, timeout=60).json()[0]
            if avance == -1:
                raise RuntimeError(f"ClimateSERV falló en la provincia {cod}")
            if avance == 100:
                r = requests.get(CLIMATESERV + "getDataFromRequest/", params={"id": pedido}, timeout=180)
                return r.json()["data"]
            time.sleep(5)
        raise TimeoutError(f"ClimateSERV no respondió para la provincia {cod}")

    # Si el rango empieza en 2019, ClimateSERV se salta todo 2020: ese año se pide aparte.
    datos = (cache(f"chirps_{cod}.json", lambda: pedir(INICIO, FIN))
             + cache(f"chirps_{cod}_2020.json", lambda: pedir(dt.date(2020, 1, 1), dt.date(2020, 12, 31))))
    salida = {}
    for d in datos:
        mm = d["value"]["avg"]
        if mm is not None and mm >= 0:  # -9999 = sin dato
            salida[dt.datetime.strptime(d["date"], "%m/%d/%Y").date()] = mm
    return salida


def open_meteo(cod, lat, lon):
    """{fecha: (temperatura media, humedad relativa media)} en el punto representativo."""
    def pedir():
        for intento in range(5):
            r = requests.get("https://archive-api.open-meteo.com/v1/archive", timeout=180, params={
                "latitude": lat, "longitude": lon, "start_date": INICIO, "end_date": FIN,
                "daily": "temperature_2m_mean,relative_humidity_2m_mean", "timezone": "America/Guayaquil"})
            if r.status_code != 429:  # límite por minuto del plan gratuito
                break
            time.sleep(65)
        r.raise_for_status()
        return r.json()["daily"]

    d = cache(f"openmeteo_{cod}.json", pedir)
    return {dt.date.fromisoformat(f): (t, h) for f, t, h in
            zip(d["time"], d["temperature_2m_mean"], d["relative_humidity_2m_mean"]) if t is not None and h is not None}


def main():
    provincias = leer_csv(DATOS / "provincias.csv")
    geo = {f["properties"]["provincia_cod"]: f["geometry"]
           for f in json.loads((DATOS / "provincias.geojson").read_text(encoding="utf-8"))["features"]}
    with ThreadPoolExecutor(4) as pool:
        lluvia = dict(zip(geo, pool.map(lambda c: chirps(c, geo[c]), geo)))
    print("CHIRPS listo")

    filas = []
    for p in provincias:
        cod = p["provincia_cod"]
        meteo = open_meteo(cod, p["lat"], p["lon"])
        semanas = defaultdict(lambda: ([], [], []))
        for fecha, mm in lluvia[cod].items():
            semanas[semana_epi(fecha)][0].append(mm)
        for fecha, (t, h) in meteo.items():
            semanas[semana_epi(fecha)][1].append(t)
            semanas[semana_epi(fecha)][2].append(h)
        for (anio, semana), (mm, t, h) in sorted(semanas.items()):
            filas.append({
                "provincia_cod": cod, "anio": anio, "semana_epi": semana,
                # semana incompleta: se deja vacía en vez de sumar de menos
                "lluvia_mm": round(sum(mm), 2) if len(mm) == 7 else "",
                "temp_media": round(sum(t) / len(t), 2) if t else "",
                "humedad": round(sum(h) / len(h), 1) if h else "",
                "semana_fin": fin_semana(anio, semana).isoformat()})
    filas.sort(key=lambda f: (f["anio"], f["semana_epi"], f["provincia_cod"]))
    escribir_csv(DATOS / "clima.csv", filas)


if __name__ == "__main__":
    main()
