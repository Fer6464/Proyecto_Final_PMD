"""Comprobaciones de la ingesta: python test_ingesta.py"""
import datetime as dt
from collections import defaultdict

from comun import DATOS, fin_semana, leer_csv, semana_epi
from extraer_casos import semana_y_anio, semanales, valor

# semanas epidemiológicas (la gaceta SE 30/2026 tiene corte 01/08/2026)
assert fin_semana(2026, 30) == dt.date(2026, 8, 1)
assert semana_epi(dt.date(2026, 8, 1)) == (2026, 30)
assert semana_epi(dt.date(2025, 12, 31)) == (2025, 53)

# números como los escribe el MSP
assert valor("8.244") == (8244, False)
assert valor("412,24") == (412.24, True)

# semana y año desde el nombre del archivo
assert semana_y_anio("dengue_2020_202001_VECTORES-0120.pdf") == (2020, 1)
assert semana_y_anio("lepto_2025_202508_Eventos_Zoo_DNVE-SE-01-30_2025.pdf") == (2025, 30)
assert semana_y_anio("dengue_2026_202611_ETV_Gaceta_45.pdf") == (2026, 45)

# acumulado -> semanal: SE 3 sin gaceta se interpola, la revisión a la baja no genera negativos
serie = {1: (10, 0), 2: (20, 0), 4: (40, 0), 5: (38, 0)}
filas = list(semanales(serie))
assert [f[0] for f in filas] == [1, 2, 3, 4, 5]
assert all(f[1] >= 0 for f in filas) and sum(f[1] for f in filas) == 38

# datos generados: totales anuales de dengue contra los que publica el MSP
casos = leer_csv(DATOS / "casos.csv")
totales = defaultdict(int)
for f in casos:
    assert int(f["casos"]) >= 0
    totales[(f["enfermedad"], int(f["anio"]))] += int(f["casos"])
for anio, oficial in {2022: 16017, 2023: 27838, 2025: 37840}.items():
    assert abs(totales[("dengue", anio)] - oficial) / oficial < 0.01, (anio, totales[("dengue", anio)])
claves = [(f["enfermedad"], f["anio"], f["semana_epi"], f["provincia_cod"]) for f in casos]
assert len(claves) == len(set(claves)), "filas duplicadas en casos.csv"

clima = leer_csv(DATOS / "clima.csv")
assert len({f["provincia_cod"] for f in clima}) == 24
for anio in range(2020, 2027):  # ningún año entero sin lluvia
    assert sum(1 for f in clima if f["anio"] == str(anio) and f["lluvia_mm"]) >= 24 * 35, anio
assert all(0 <= float(f["lluvia_mm"]) < 2000 for f in clima if f["lluvia_mm"])
assert all(0 <= float(f["humedad"]) <= 100 for f in clima if f["humedad"])

satelite = leer_csv(DATOS / "satelite.csv")
assert len(satelite) == len({(f["provincia_cod"], f["anio"], f["semana_epi"]) for f in satelite})
assert all(0 <= float(f["pct_agua"]) <= 100 for f in satelite if f["pct_agua"])

print("OK")
