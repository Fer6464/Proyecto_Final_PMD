"""Genera data/provincias.csv y data/provincias.geojson desde HDX (límites y población)."""
import csv
import io
import json
import zipfile

import requests
from shapely.geometry import mapping, shape

from comun import CRUDOS, DATOS, escribir_csv

HDX = "https://data.humdata.org/dataset/"
LIMITES = HDX + "ab3c7592-3b0c-41cd-999a-2919a6b243f2/resource/cebeb2be-8933-4339-9364-e1c0ecb98dc8/download/ecu_admin_boundaries.geojson.zip"
POBLACION = HDX + "538a4523-8d2f-4875-b2c6-e7ba2b85fcd8/resource/35aadfff-a5c2-4de2-8c70-2202b7d96828/download/ecu_admpop_adm1_2020.csv"


def main():
    zip_local = CRUDOS / "limites.zip"
    if not zip_local.exists():
        CRUDOS.mkdir(parents=True, exist_ok=True)
        r = requests.get(LIMITES, timeout=300)
        r.raise_for_status()
        zip_local.write_bytes(r.content)
    with zipfile.ZipFile(zip_local) as z:
        limites = json.loads(z.read("ecu_admin1.geojson").decode("utf-8"))

    r = requests.get(POBLACION, timeout=120)
    r.raise_for_status()
    poblacion = {f["ADM1_PCODE"][2:]: f for f in csv.DictReader(io.StringIO(r.content.decode("utf-8-sig")))}

    filas, features = [], []
    for f in limites["features"]:
        p = f["properties"]
        cod = p["adm1_srcid"][2:]
        if cod not in poblacion or not 1 <= int(cod) <= 24:  # fuera: zonas no delimitadas
            continue
        geom = shape(f["geometry"])
        centro = geom.representative_point()
        hab, area = int(float(poblacion[cod]["T_TL"])), round(p["area_sqkm"], 1)
        filas.append({"provincia_cod": cod, "nombre": p["adm1_name"], "poblacion": hab, "area_km2": area,
                      "densidad": round(hab / area, 2), "lat": round(centro.y, 4), "lon": round(centro.x, 4)})
        features.append({"type": "Feature", "properties": {"provincia_cod": cod, "nombre": p["adm1_name"]},
                         "geometry": mapping(geom.simplify(0.01))})

    filas.sort(key=lambda x: x["provincia_cod"])
    assert len(filas) == 24, f"se esperaban 24 provincias, hay {len(filas)}"
    escribir_csv(DATOS / "provincias.csv", filas)
    (DATOS / "provincias.geojson").write_text(
        json.dumps({"type": "FeatureCollection", "features": features}, ensure_ascii=False), encoding="utf-8")


if __name__ == "__main__":
    main()
