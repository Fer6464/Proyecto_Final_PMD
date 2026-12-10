"""Extrae de las gacetas del MSP los casos por provincia y semana epidemiológica.

Las tablas traen el ACUMULADO del año hasta la semana N, así que los casos de la
semana salen de restar gacetas consecutivas. Dengue 2025-2026 solo publica tasas
por 100 mil habitantes: esos casos se estiman (columna estimado=1).
"""
import logging
import re
from collections import Counter, defaultdict
from concurrent.futures import ProcessPoolExecutor

import pdfplumber

from comun import CRUDOS, DATOS, escribir_csv, fin_semana, leer_csv, sin_tildes

logging.getLogger("pdfminer").setLevel(logging.ERROR)
FECHA_CORTE = "2026-12-10"  # día en que se descargaron las gacetas

PROVINCIAS = [  # (código INEC, patrón sobre el texto sin tildes)
    ("01", r"AZUAY"), ("02", r"BOLIVAR"), ("03", r"CA[NÑ]?AR\b"), ("04", r"CARCHI"), ("05", r"COTOPAXI"),
    ("06", r"CHIMBORAZO"), ("07", r"EL ORO"), ("08", r"ESMERALDAS"), ("09", r"GUAYAS"), ("10", r"IMBABURA"),
    ("11", r"LOJA"), ("12", r"LOS RIOS"), ("13", r"MANABI"), ("14", r"MORONA"), ("15", r"NAPO"),
    ("16", r"PASTAZA"), ("17", r"PICHINCHA"), ("18", r"TUNGURAHUA"), ("19", r"ZAMORA"), ("20", r"GALAPAGOS"),
    ("21", r"SUCUMBIOS"), ("22", r"ORELLANA"), ("23", r"SANTO D|STO\.? DOMINGO"),
    ("24", r"SANTA ELE"),
]
NUMERO = re.compile(r"^\d[\d.,]*%?$")


def valor(texto):
    """'8.244' -> 8244 (miles); '412,24' o '14.8' -> decimal. Devuelve (número, es_decimal)."""
    if re.fullmatch(r"\d{1,3}(\.\d{3})+", texto):
        return float(texto.replace(".", "")), False
    if re.fullmatch(r"\d{1,3}(\.\d{3})*,\d+", texto):
        return float(texto.replace(".", "").replace(",", ".")), True
    if re.fullmatch(r"\d+[.,]\d{1,2}", texto):
        return float(texto.replace(",", ".")), True
    if texto.isdigit():
        return float(texto), False
    return None, False


def provincia(texto):
    return next((c for c, patron in PROVINCIAS if re.match(patron, texto)), None)


def numeros_a_la_derecha(palabras, limite_x):
    """Une '3 413' (miles separados por espacio) y devuelve los valores de las celdas."""
    celdas = []
    for w in palabras:
        if w["x0"] > limite_x or not NUMERO.match(w["text"]):
            if celdas or provincia(sin_tildes(w["text"])):
                break  # otra provincia antes de los números: era una etiqueta del mapa
            continue  # resto del nombre: 'SANTIAGO', 'CHINCHIPE', 'DOMI..'
        alto = w["bottom"] - w["top"]
        if celdas and w["x0"] - celdas[-1][1] < alto * 0.6 and len(w["text"]) == 3 and w["text"].isdigit():
            celdas[-1] = [celdas[-1][0] + w["text"], w["x1"]]
        else:
            celdas.append([w["text"], w["x1"]])
    return [valor(c[0]) for c in celdas if valor(c[0])[0] is not None]


def filas_de_pagina(pagina, una_columna=False, flujo=False):
    """{codigo: (total, es_tasa)} y el total nacional de la tabla, si aparece."""
    filas, total = {}, None
    palabras = sorted(pagina.extract_words(x_tolerance=1.5, use_text_flow=flujo), key=lambda w: (w["top"], w["x0"]))
    for w in palabras:
        if w["x0"] > pagina.width * 0.5:
            continue
        # La fila se arma alrededor de cada palabra: las etiquetas del mapa desalinean las líneas.
        centro, alto = (w["top"] + w["bottom"]) / 2, w["bottom"] - w["top"]
        derecha = sorted((x for x in palabras if x["x0"] > w["x0"]
                          and abs((x["top"] + x["bottom"]) / 2 - centro) < alto * 0.45), key=lambda x: x["x0"])
        nombre = sin_tildes(" ".join(x["text"] for x in [w] + derecha[:2]))
        cod = provincia(nombre)
        es_total = sin_tildes(w["text"]) == "TOTAL"
        if not cod and not es_total:
            continue
        nums = numeros_a_la_derecha(derecha, w["x0"] + pagina.width * 0.5)
        if una_columna:  # gacetas viejas de leptospirosis: solo 'SE 1 a SE n'
            if not nums or nums[0][1]:
                continue
            if cod:
                filas.setdefault(cod, (nums[0][0], False))
            elif filas and total is None:
                total = nums[0][0]
            continue
        # Autocomprobación: las columnas deben sumar la columna Total. Lo que siga (mapa) se ignora.
        for k in range(len(nums), 1, -1):
            *partes, (ultimo, _) = nums[:k]
            es_tasa = any(d for _, d in nums[:k])
            if abs(sum(v for v, _ in partes) - ultimo) <= (max(0.35, ultimo * 0.001) if es_tasa else 0):
                break
        else:
            continue
        if cod:
            filas.setdefault(cod, (ultimo, es_tasa))
        elif filas and total is None and not es_tasa:
            total = ultimo
    return filas, total


def casos_al_final(pagina, texto):
    """Formato 2026 desde la SE 31: varias columnas de tasas y casos; la última es el total de casos."""
    m = re.search(r"SE HAN (?:NOTIFICADO|REGISTRADO)\s+(\d{1,3}(?:[ .]\d{3})+|\d+)\s+CASOS",
                  sin_tildes(texto).replace("\n", " "))
    if not m:
        return None
    total = float(re.sub(r"\D", "", m.group(1)))
    filas = {}
    palabras = sorted(pagina.extract_words(x_tolerance=1.5), key=lambda w: (w["top"], w["x0"]))
    for w in palabras:
        if w["x0"] > pagina.width * 0.2:
            continue
        centro, alto = (w["top"] + w["bottom"]) / 2, w["bottom"] - w["top"]
        derecha = sorted((x for x in palabras if w["x0"] < x["x0"] < pagina.width * 0.61
                          and abs((x["top"] + x["bottom"]) / 2 - centro) < alto * 0.6), key=lambda x: x["x0"])
        cod = provincia(sin_tildes(" ".join(x["text"] for x in [w] + derecha[:2])))
        nums = [valor(x["text"]) for x in derecha if valor(x["text"])[0] is not None]
        if cod and len(nums) >= 3 and not nums[-1][1] and any(d for _, d in nums):
            filas.setdefault(cod, (nums[-1][0], False))
    if len(filas) >= 20 and abs(sum(v for v, _ in filas.values()) - total) <= total * 0.01:
        return filas, total


def leer_tabla(pagina, enfermedad):
    """Prueba las variantes de lectura; gana la primera cuyas provincias suman el total publicado."""
    minimo = 12 if enfermedad == "dengue" else 4
    respaldo = None
    for una_columna, flujo in ((False, False), (False, True), (True, False), (True, True)):
        if una_columna and enfermedad == "dengue":
            break
        filas, total = filas_de_pagina(pagina, una_columna, flujo)
        if len(filas) < minimo:
            continue
        es_tasa = all(t for _, t in filas.values())
        if total and not es_tasa and abs(sum(v for v, _ in filas.values()) - total) <= max(2, total * 0.01):
            return filas, total
        if not una_columna and (respaldo is None or len(filas) > len(respaldo[0])):
            respaldo = (filas, total)
    return respaldo


def semana_y_anio(nombre):
    anio_pagina = int(nombre.split("_")[1])
    archivo = nombre.split("_", 3)[3].rsplit(".", 1)[0]
    semana = None
    for patron in (r"(?:VECTORES|ZOONOTICAS)[-_ ]*(\d{2})20$",  # 'VECTORES-0120' = SE 01 de 2020
                   r"SE[-_ ]*0?1[-_](\d{1,2})(?!\d)", r"SE[-_ ]*(\d{1,2})(?!\d)",
                   r"GACETA[-_ ]+(\d{1,2})(?!\d)", r"[-_](\d{1,2})(?:[-_]20\d\d)?[-_]*(?:ZOONOTICAS)?$"):
        m = re.search(patron, sin_tildes(archivo))
        if m and 1 <= int(m.group(1)) <= 53:
            semana = int(m.group(1))
            break
    # El año es el de la página del MSP; si la gaceta se subió antes de que esa semana
    # terminara, es del año anterior (p. ej. la SE 52 subida en enero).
    anio, subida = anio_pagina, nombre.split("_")[2]
    if semana and fin_semana(anio, semana).strftime("%Y%m") > subida:
        anio -= 1
    return anio, semana


def procesar(ruta):
    enfermedad = ruta.name.split("_")[0]
    try:
        with pdfplumber.open(ruta) as pdf:
            mejor = None
            for pagina in pdf.pages[:8]:
                texto = pagina.extract_text() or ""
                plano = sin_tildes(texto)
                if enfermedad == "dengue":
                    sirve = "DENGUE" in plano and "LEISHMANIA SE" not in plano
                else:
                    sirve = "LEPTOS" in plano
                if not sirve:
                    continue
                tabla = (enfermedad == "dengue" and casos_al_final(pagina, texto)) or leer_tabla(pagina, enfermedad)
                if tabla:
                    mejor = (*tabla, texto)
                    break
    except Exception as e:  # PDF corrupto: se reporta y se sigue
        return {"archivo": ruta.name, "error": f"no se pudo leer: {e}"}
    if not mejor:
        return {"archivo": ruta.name, "error": "sin tabla por provincia legible"}
    filas, total, texto = mejor
    anio, semana = semana_y_anio(ruta.name)
    if not semana:
        return {"archivo": ruta.name, "error": "no se identificó la semana"}
    es_tasa = Counter(t for _, t in filas.values()).most_common(1)[0][0]
    valores = {c: v for c, (v, t) in filas.items() if t == es_tasa or v == int(v)}
    if es_tasa:
        m = re.search(r"SE\s*%d\s+(?:SE\s+)?HAN?\s+(?:NOTIFICADO|REGISTRADO)\D{0,40}?(\d{1,3}(?:[ .]?\d{3})+|\d+)\s+CASOS"
                      % semana, sin_tildes(texto).replace("\n", " "))
        m = m or re.search(r"REGISTRADO UN TOTAL DE\s+(\d{1,3}(?:[ .]?\d{3})*)\s+CASOS", sin_tildes(texto))
        total = float(re.sub(r"\D", "", m.group(1))) if m else None
    elif total and abs(sum(valores.values()) - total) > max(2, total * 0.01):
        return {"archivo": ruta.name, "error": f"las provincias suman {sum(valores.values()):.0f}, la tabla dice {total:.0f}"}
    return {"archivo": ruta.name, "enfermedad": "dengue" if enfermedad == "dengue" else "leptospirosis",
            "anio": anio, "semana": semana, "valores": valores, "tasa": es_tasa, "total": total}


def acumulados(gacetas, poblacion):
    """{(enfermedad, año, provincia): {semana: (acumulado, estimado)}}"""
    elegida = {}
    for g in gacetas:  # si hay dos gacetas de la misma semana, gana la de conteos y la más completa
        clave = (g["enfermedad"], g["anio"], g["semana"])
        puntaje = (not g["tasa"], len(g["valores"]), g["archivo"])
        if clave not in elegida or puntaje > elegida[clave][0]:
            elegida[clave] = (puntaje, g)
    # El MSP a veces republica la tabla anterior: dengue sin casos nuevos = gaceta repetida, se interpola.
    previo = {}
    for clave in sorted(elegida):
        g = elegida[clave][1]
        if clave[0] != "dengue":
            continue
        nacional = g["total"] or (None if g["tasa"] else sum(g["valores"].values()))
        if nacional and clave[1] in previo and 0 <= nacional / previo[clave[1]] - 1 < 0.002:
            del elegida[clave]
        elif nacional:
            previo[clave[1]] = nacional
    series = defaultdict(dict)
    for (enfermedad, anio, semana), (_, g) in elegida.items():
        if g["tasa"]:
            casos = {c: v * poblacion[c] / 100_000 for c, v in g["valores"].items()}
            if g["total"] and 0.7 < g["total"] / sum(casos.values()) < 1.3:
                factor = g["total"] / sum(casos.values())  # ajusta al total nacional publicado
                casos = {c: v * factor for c, v in casos.items()}
        else:
            casos = g["valores"]
        for cod in poblacion:  # provincia ausente de la tabla = 0 casos acumulados
            series[(enfermedad, anio, cod)][semana] = (round(casos.get(cod, 0)), int(g["tasa"]))
    return series


def semanales(serie):
    """De acumulados a casos por semana. Semanas sin gaceta se interpolan."""
    semanas = sorted(serie)
    valores = [serie[s][0] for s in semanas]
    # Descarta un salto aislado (error de lectura): fuera de línea con sus dos vecinos.
    for i in range(1, len(valores) - 1):
        antes, despues = valores[i - 1], valores[i + 1]
        if antes <= despues and not antes <= valores[i] <= despues and abs(valores[i] - despues) > max(5, despues * 0.2):
            valores[i] = round((antes + despues) / 2)
    # El MSP revisa a la baja: manda la gaceta más reciente y el acumulado nunca decrece.
    for i in range(len(valores) - 2, -1, -1):
        valores[i] = min(valores[i], valores[i + 1])
    prev_semana, prev = 0, 0
    for semana, acumulado in zip(semanas, valores):
        hueco = semana - prev_semana
        estimado = serie[semana][1] or int(hueco > 1)
        ya = prev
        for k in range(1, hueco + 1):
            hasta = prev + round((acumulado - prev) * k / hueco)
            yield prev_semana + k, hasta - ya, hasta, estimado
            ya = hasta
        prev_semana, prev = semana, acumulado


def main():
    pdfs = sorted((CRUDOS / "pdf").glob("*.pdf"))
    with ProcessPoolExecutor() as pool:
        resultados = list(pool.map(procesar, pdfs))
    buenas = [r for r in resultados if "error" not in r and r["anio"] >= 2020]
    malas = [r for r in resultados if "error" in r]
    print(f"{len(buenas)} gacetas extraídas, {len(malas)} descartadas")
    escribir_csv(DATOS / "gacetas_descartadas.csv", malas or [{"archivo": "", "error": ""}])

    poblacion = {p["provincia_cod"]: int(p["poblacion"]) for p in leer_csv(DATOS / "provincias.csv")}
    filas = []
    for (enfermedad, anio, cod), serie in sorted(acumulados(buenas, poblacion).items()):
        for semana, casos, acumulado, estimado in semanales(serie):
            filas.append({"provincia_cod": cod, "anio": anio, "semana_epi": semana, "enfermedad": enfermedad,
                          "casos": casos, "casos_acumulados": acumulado, "estimado": estimado,
                          "semana_fin": fin_semana(anio, semana).isoformat(), "fecha_corte": FECHA_CORTE})
    filas.sort(key=lambda f: (f["enfermedad"], f["anio"], f["semana_epi"], f["provincia_cod"]))
    escribir_csv(DATOS / "casos.csv", filas)


if __name__ == "__main__":
    main()
