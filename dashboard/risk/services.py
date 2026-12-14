import csv
import json
from collections import defaultdict
from pathlib import Path
from django.conf import settings


def _cod(val) -> str:
    try:
        return f"{int(float(val)):02d}"
    except (TypeError, ValueError):
        return str(val or "").strip().zfill(2)


def _float(val, default=0.0) -> float:
    try:
        if val is None or str(val).strip() in ("", "nan", "NaN", "None"):
            return default
        return float(val)
    except (TypeError, ValueError):
        return default


def _int(val, default=0) -> int:
    try:
        return int(float(val))
    except (TypeError, ValueError):
        return default


def _leer_csv(ruta: Path) -> list[dict]:
    if not ruta.exists():
        return []
    try:
        with ruta.open("r", encoding="utf-8", newline="") as f:
            return list(csv.DictReader(f))
    except OSError:
        return []


def _accion_recomendada(nivel: str) -> str:
    if nivel == "alto":
        return "Despliegue inmediato: fumigación y brigadas MSP"
    if nivel == "medio":
        return "Vigilancia reforzada y control de criaderos"
    return "Monitoreo epidemiológico rutinario"


def _cargar_provincias() -> dict[str, dict]:
    provincias = {}
    for row in _leer_csv(settings.DATA_DIR / "provincias.csv"):
        cod = _cod(row.get("provincia_cod"))
        provincias[cod] = {
            "provincia_cod": cod,
            "nombre": row.get("nombre", cod),
            "poblacion": _int(row.get("poblacion")),
            "densidad": _float(row.get("densidad")),
        }
    return provincias


def _respaldo_desde_raw(enfermedad: str) -> tuple[list[dict], list[dict]]:
    """Genera alertas y serie temporal desde data/*.csv si Spark aún no escribe salida/."""
    provincias = _cargar_provincias()
    clima_map = {}
    for r in _leer_csv(settings.DATA_DIR / "clima.csv"):
        k = (_cod(r.get("provincia_cod")), _int(r.get("anio")), _int(r.get("semana_epi")))
        clima_map[k] = {
            "lluvia_mm": _float(r.get("lluvia_mm")),
            "temp_media": _float(r.get("temp_media")),
            "humedad": _float(r.get("humedad")),
        }

    casos_rows = [
        r for r in _leer_csv(settings.DATA_DIR / "casos.csv")
        if (r.get("enfermedad") or "").strip().lower() == enfermedad
    ]
    if not casos_rows:
        return [], []

    # Promedio histórico simple como umbral de respaldo
    hist = defaultdict(list)
    for r in casos_rows:
        if 2020 <= _int(r.get("anio")) <= 2024:
            hist[(_cod(r.get("provincia_cod")), _int(r.get("semana_epi")))].append(_float(r.get("casos")))

    umbrales = {}
    for k, vals in hist.items():
        media = sum(vals) / len(vals)
        var = sum((x - media) ** 2 for x in vals) / max(len(vals) - 1, 1)
        umbrales[k] = round(media + 2 * (var ** 0.5), 2)

    serie = []
    por_semana = defaultdict(list)
    for r in casos_rows:
        cod = _cod(r.get("provincia_cod"))
        anio = _int(r.get("anio"))
        sem = _int(r.get("semana_epi"))
        casos = _float(r.get("casos"))
        clima = clima_map.get((cod, anio, sem), {})
        lluvia = clima.get("lluvia_mm", 0.0)
        umbral = umbrales.get((cod, sem), 0.0)
        item = {
            "provincia_cod": cod,
            "nombre": provincias.get(cod, {}).get("nombre", cod),
            "anio": anio,
            "semana_epi": sem,
            "semana_fin": r.get("semana_fin", ""),
            "casos": casos,
            "umbral": umbral,
            "lluvia_mm": lluvia,
            "lluvia_acum_4sem": lluvia * 4,
            "temp_media": clima.get("temp_media", 0.0),
            "humedad": clima.get("humedad", 0.0),
            "pct_agua": 0.0,
            "densidad": provincias.get(cod, {}).get("densidad", 0.0),
        }
        serie.append(item)
        por_semana[(anio, sem)].append(item)

    ultima_clave = max(por_semana.keys())
    filas_ult = por_semana[ultima_clave]
    max_casos = max((x["casos"] for x in filas_ult), default=1.0) or 1.0
    max_lluvia = max((x["lluvia_mm"] for x in filas_ult), default=1.0) or 1.0

    alertas = []
    for x in filas_ult:
        ratio = min(x["casos"] / max(x["umbral"], 1.0), 1.5) / 1.5 if x["umbral"] > 0 else x["casos"] / max_casos
        prob = round(min(max(0.65 * ratio + 0.35 * (x["lluvia_mm"] / max_lluvia), 0.02), 0.99), 4)
        nivel = "alto" if prob >= 0.66 else ("medio" if prob >= 0.33 else "bajo")
        alertas.append({
            **x,
            "enfermedad": enfermedad,
            "prob_brote": prob,
            "nivel": nivel,
            "modelo": "respaldo-local",
            "generado_en": "",
        })

    alertas.sort(key=lambda a: (-a["prob_brote"], -a["casos"]))
    for idx, a in enumerate(alertas, start=1):
        a["ranking"] = idx
        a["accion"] = _accion_recomendada(a["nivel"])

    return alertas, serie


def obtener_datos_dashboard(enfermedad: str = "dengue", provincia_cod: str = "ALL", semana_sel: str = "") -> dict:
    enfermedad = enfermedad.strip().lower()
    if enfermedad not in ("dengue", "leptospirosis"):
        enfermedad = "dengue"

    alertas_path = settings.SALIDA_DIR / "alertas.csv"
    variables_path = settings.SALIDA_DIR / "variables.csv"
    ultima_path = settings.SALIDA_DIR / "ultima_semana.json"

    meta_stream = {}
    if ultima_path.exists():
        try:
            meta_stream = json.loads(ultima_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            meta_stream = {}

    raw_alertas = [
        r for r in _leer_csv(alertas_path)
        if (r.get("enfermedad") or "").strip().lower() == enfermedad
    ]

    fuente = "streaming" if raw_alertas else "respaldo"
    semanas_disponibles = []
    alertas_semana = []
    serie_base = []

    if raw_alertas:
        semanas_set = sorted(
            {(_int(r.get("anio")), _int(r.get("semana_epi"))) for r in raw_alertas},
            reverse=True,
        )
        semanas_disponibles = [f"{a}-SE{s:02d}" for a, s in semanas_set]

        if semana_sel and "-SE" in semana_sel:
            partes = semana_sel.split("-SE")
            clave_obj = (_int(partes[0]), _int(partes[1]))
            if clave_obj not in semanas_set:
                clave_obj = semanas_set[0]
        else:
            clave_obj = semanas_set[0]

        for r in raw_alertas:
            if (_int(r.get("anio")), _int(r.get("semana_epi"))) == clave_obj:
                nivel = (r.get("nivel") or "bajo").strip().lower()
                alertas_semana.append({
                    "provincia_cod": _cod(r.get("provincia_cod")),
                    "nombre": r.get("nombre") or _cod(r.get("provincia_cod")),
                    "anio": _int(r.get("anio")),
                    "semana_epi": _int(r.get("semana_epi")),
                    "semana_fin": r.get("semana_fin", ""),
                    "enfermedad": enfermedad,
                    "prob_brote": round(_float(r.get("prob_brote")), 4),
                    "nivel": nivel,
                    "ranking": _int(r.get("ranking")),
                    "casos": round(_float(r.get("casos")), 1),
                    "umbral": round(_float(r.get("umbral")), 1),
                    "lluvia_acum_4sem": round(_float(r.get("lluvia_acum_4sem")), 1),
                    "pct_agua": round(_float(r.get("pct_agua")), 2),
                    "temp_media": round(_float(r.get("temp_media")), 1),
                    "humedad": round(_float(r.get("humedad")), 1),
                    "densidad": round(_float(r.get("densidad")), 1),
                    "modelo": r.get("modelo", "reglas"),
                    "generado_en": r.get("generado_en", ""),
                    "accion": _accion_recomendada(nivel),
                })
        alertas_semana.sort(key=lambda x: (x["ranking"] or 999, -x["prob_brote"]))

        # Serie temporal: combina histórico de variables.csv con las alertas más recientes
        vars_rows = [
            r for r in _leer_csv(variables_path)
            if (r.get("enfermedad") or "").strip().lower() == enfermedad
        ]
        if vars_rows:
            for r in vars_rows:
                serie_base.append({
                    "provincia_cod": _cod(r.get("provincia_cod")),
                    "nombre": r.get("nombre") or _cod(r.get("provincia_cod")),
                    "anio": _int(r.get("anio")),
                    "semana_epi": _int(r.get("semana_epi")),
                    "semana_fin": r.get("semana_fin", ""),
                    "casos": _float(r.get("casos")),
                    "umbral": _float(r.get("umbral")),
                    "lluvia_mm": _float(r.get("lluvia_mm")),
                    "lluvia_acum_4sem": _float(r.get("lluvia_acum_4sem")),
                })
        else:
            for r in raw_alertas:
                serie_base.append({
                    "provincia_cod": _cod(r.get("provincia_cod")),
                    "nombre": r.get("nombre") or _cod(r.get("provincia_cod")),
                    "anio": _int(r.get("anio")),
                    "semana_epi": _int(r.get("semana_epi")),
                    "semana_fin": r.get("semana_fin", ""),
                    "casos": _float(r.get("casos")),
                    "umbral": _float(r.get("umbral")),
                    "lluvia_mm": _float(r.get("lluvia_acum_4sem")) / 4.0,
                    "lluvia_acum_4sem": _float(r.get("lluvia_acum_4sem")),
                })
    else:
        alertas_semana, serie_base = _respaldo_desde_raw(enfermedad)
        if alertas_semana:
            semanas_disponibles = [f"{alertas_semana[0]['anio']}-SE{alertas_semana[0]['semana_epi']:02d}"]

    # Filtrar y agrupar evolución temporal (últimas 52 semanas disponibles)
    prov_filtro = _cod(provincia_cod) if provincia_cod and provincia_cod != "ALL" else "ALL"
    agrupado = defaultdict(lambda: {"casos": 0.0, "umbral": 0.0, "lluvia_sum": 0.0, "n": 0, "semana_fin": ""})

    for row in serie_base:
        if prov_filtro != "ALL" and row["provincia_cod"] != prov_filtro:
            continue
        k = (row["anio"], row["semana_epi"])
        g = agrupado[k]
        g["casos"] += row["casos"]
        g["umbral"] += row["umbral"]
        g["lluvia_sum"] += row["lluvia_mm"]
        g["n"] += 1
        if row["semana_fin"]:
            g["semana_fin"] = row["semana_fin"]

    claves_ordenadas = sorted(agrupado.keys())[-52:]
    evolucion = []
    for anio, sem in claves_ordenadas:
        g = agrupado[(anio, sem)]
        evolucion.append({
            "etiqueta": f"{anio}-SE{sem:02d}",
            "semana_fin": g["semana_fin"],
            "casos": round(g["casos"], 1),
            "umbral": round(g["umbral"], 1),
            "lluvia_mm": round(g["lluvia_sum"] / max(g["n"], 1), 1),
        })

    # KPIs de la semana activa
    n_alto = sum(1 for a in alertas_semana if a["nivel"] == "alto")
    n_medio = sum(1 for a in alertas_semana if a["nivel"] == "medio")
    n_bajo = sum(1 for a in alertas_semana if a["nivel"] == "bajo")
    total_casos = round(sum(a["casos"] for a in alertas_semana), 1)
    lluvia_prom = round(
        sum(a["lluvia_acum_4sem"] for a in alertas_semana) / max(len(alertas_semana), 1),
        1,
    )
    top_prov = alertas_semana[0] if alertas_semana else None

    semana_activa = (
        f"{alertas_semana[0]['anio']}-SE{alertas_semana[0]['semana_epi']:02d}"
        if alertas_semana
        else "Sin datos"
    )

    return {
        "fuente": fuente,
        "enfermedad": enfermedad,
        "provincia_seleccionada": prov_filtro,
        "semana_activa": semana_activa,
        "semana_fin": alertas_semana[0]["semana_fin"] if alertas_semana else "",
        "semanas_disponibles": semanas_disponibles[:60],
        "modelo_activo": alertas_semana[0]["modelo"] if alertas_semana else "—",
        "actualizado": meta_stream.get("actualizado") or (alertas_semana[0]["generado_en"] if alertas_semana else ""),
        "kpis": {
            "provincias_alto": n_alto,
            "provincias_medio": n_medio,
            "provincias_bajo": n_bajo,
            "total_casos": total_casos,
            "lluvia_acum_prom": lluvia_prom,
            "top_provincia": top_prov["nombre"] if top_prov else "—",
            "top_prob": round(top_prov["prob_brote"] * 100, 1) if top_prov else 0.0,
        },
        "provincias": alertas_semana,
        "evolucion": evolucion,
    }