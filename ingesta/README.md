# Parte A: datos e ingesta

Unidad de análisis: **provincia × semana epidemiológica** (domingo a sábado).
Clave de todas las tablas: `provincia_cod` (código INEC de 2 dígitos, `01`–`24`; leerlo como texto), `anio`, `semana_epi`.

## Archivos listos para usar (`data/`)

| Archivo | Columnas además de la clave | Fuente |
|---|---|---|
| `casos.csv` | `enfermedad` (dengue / leptospirosis), `casos` (nuevos en la semana), `casos_acumulados`, `estimado`, `semana_fin`, `fecha_corte` | Gacetas del MSP (PDF) |
| `clima.csv` | `lluvia_mm` (suma semanal), `temp_media` (°C), `humedad` (%), `semana_fin` | CHIRPS vía ClimateSERV; Open-Meteo (ERA5) |
| `provincias.csv` | `nombre`, `poblacion`, `area_km2`, `densidad`, `lat`, `lon` (sin `anio` ni `semana_epi`) | HDX: límites y proyección 2020 |
| `provincias.geojson` | polígonos simplificados para el mapa del dashboard | HDX |
| `satelite.csv` | `pct_agua` (% del área con agua estancada) | Sentinel-1 en Earth Engine (`satelite_gee.py`) |
| `gacetas_descartadas.csv` | PDF que no se pudieron leer y por qué | |

## Cómo regenerarlos

```bash
cd ingesta
pip install -r requirements.txt
python provincias.py
python descargar_gacetas.py      # ~700 PDF, ~800 MB en data/raw (fuera de Git)
python extraer_casos.py          # ~3 min
python clima.py                  # ~10 min
python test_ingesta.py
```

### Agua estancada (requiere cuenta de Earth Engine)

```bash
earthengine authenticate
python satelite_gee.py --proyecto TU-PROYECTO
```

Para la captura del informe, pegar `mapa_agua_gee.js` en https://code.earthengine.google.com.

## Productores Kafka

Publican en `casos-reportados` y `clima`; cada mensaje es una fila del CSV en JSON, con clave `provincia_cod`.

```bash
python productor.py --servidor localhost:9092 --desde 2020 --pausa 2
python productor.py --simular --desde 2026 --pausa 0     # sin Kafka
```

## Método y limitaciones (para el informe)

- **Fecha de corte:** 10 de diciembre de 2026. Los datos del MSP son preliminares.
- Las tablas del MSP son **acumuladas** (SE 1 a SE n). Los casos semanales son la diferencia entre gacetas consecutivas. Cuando el MSP revisa un acumulado a la baja, manda la gaceta más reciente (nunca hay casos negativos).
- Cada tabla se valida: las columnas deben sumar el total de la fila y las provincias, el total nacional. Lo que no cuadra se descarta.
- `estimado = 1`: la semana no tenía gaceta legible (se interpola entre las vecinas) o la gaceta solo traía **tasas por 100 mil habitantes** (dengue 2025 y 2026 hasta la SE 30), que se convierten a casos con la población y se ajustan al total nacional publicado.
- Los saltos de una sola semana (p. ej. un valor muy alto tras varias estimadas) suelen venir de actualizaciones atrasadas del MSP.
- Leptospirosis tiene pocos casos por provincia y semana, y más huecos que dengue, sobre todo 2020–2022.
- La temperatura y la humedad son de un punto representativo por provincia; la lluvia es el promedio de todo el polígono.
- `pct_agua`: VH < -22 dB en pendiente < 5°, sin agua permanente, con imágenes de los 12 días que terminan en la semana. Es un indicador aproximado (suelo liso o arena también se ven oscuros en radar). Vacío = sin imagen.
- CHIRPS llega hasta el 30 de septiembre de 2026: `lluvia_mm` queda vacía desde la SE 39/2026.
- La población es la proyección 2020 y se usa para todos los años.
