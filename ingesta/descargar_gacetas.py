"""Descarga las gacetas semanales del MSP (dengue y leptospirosis) a data/raw/pdf."""
import re
from concurrent.futures import ThreadPoolExecutor

import requests

from comun import ANIOS, CRUDOS

SITIO = "https://www.salud.gob.ec/"
UA = {"User-Agent": "Mozilla/5.0"}


def pagina(enfermedad, anio):
    if enfermedad == "dengue":
        return f"gacetas-vectoriales-{anio}/"
    return f"{'enfermedades-zoonoticas' if anio <= 2023 else 'gacetas-enfermedades-zoonoticas'}-{anio}/"


def enlaces():
    for enfermedad in ("dengue", "lepto"):
        for anio in ANIOS:
            html = requests.get(SITIO + pagina(enfermedad, anio), headers=UA, timeout=90).text
            for url in sorted(set(re.findall(r'https?://(?:www\.)?salud\.gob\.ec/[^"\'<> ]+\.pdf', html, re.I))):
                # nombre: enfermedad_añoDeLaPagina_AAAAMM_archivo.pdf
                resto = re.sub(r".*/uploads/(\d{4})/(\d{2})/", r"\1\2_", url)
                yield url, f"{enfermedad}_{anio}_{resto}"


def bajar(par):
    url, nombre = par
    destino = CRUDOS / "pdf" / nombre
    if destino.exists() and destino.stat().st_size:
        return None
    try:
        r = requests.get(url, headers=UA, timeout=180)
        r.raise_for_status()
        destino.write_bytes(r.content)
    except requests.RequestException as e:
        return f"FALLO {url}: {e}"


def main():
    (CRUDOS / "pdf").mkdir(parents=True, exist_ok=True)
    lista = list(enlaces())
    print(f"{len(lista)} gacetas publicadas")
    with ThreadPoolExecutor(5) as pool:
        for error in filter(None, pool.map(bajar, lista)):
            print(error)


if __name__ == "__main__":
    main()
