# Sistema de alerta temprana de brotes post-inundación (dengue y leptospirosis)

Clúster de procesamiento masivo (HDFS + Kafka + Spark) que recibe casos del MSP, lluvia, clima y agua
estancada por satélite, y calcula por provincia y semana epidemiológica la probabilidad de brote en las
próximas 2 a 4 semanas, con un ranking para priorizar la intervención.

```
data/*.csv ──► HDFS /raw ──► Spark batch ──► HDFS /processed/variables (Parquet) ──► modelo (parte C) ──► HDFS /models
                                                                                          │
productor.py ──► Kafka [casos-reportados, clima] ──► Spark Structured Streaming ◄─────────┘
                                                           │
                                                           ├──► Kafka [alertas-riesgo]
                                                           ├──► HDFS /processed/alertas
                                                           └──► salida/alertas.csv ──► dashboard (Django)
```

## Requisitos

- Docker Desktop (probado para Mac M1/M2 y Linux). Darle **al menos 5 GB de RAM** en
  *Settings → Resources*.
- ~4 GB libres de disco para las imágenes.

## Levantar todo (un solo comando)

```bash
git clone https://github.com/Fer6464/Proyecto_Final_PMD.git
cd Proyecto_Final_PMD
docker compose up -d --build
```

La primera vez tarda unos minutos (descarga imágenes y construye la de Spark). El orden lo controla
`depends_on`:

1. `namenode`, `datanode`, `kafka`, `spark-master`, `spark-worker` arrancan.
2. `hdfs-init` crea `/raw`, `/processed` y `/models` y sube los CSV de `data/` a `/raw`.
   `kafka-init` crea los tópicos `casos-reportados`, `clima` y `alertas-riesgo`.
3. `spark-batch` limpia, une y calcula las variables → Parquet en `/processed/variables`
   (particionado por `anio` y `semana_epi`). Deja una copia en `salida/variables.csv`.
4. `spark-streaming` queda escuchando Kafka y publica alertas.
5. `productor` reproduce 2025–2026 (una semana cada 3 s, ≈5 min en total).

Entrar al dashboard luego de levantar todo el docker: http://localhost:8000

Ver el estado y los logs:

```bash
docker compose ps -a
docker compose logs -f spark-streaming     # alertas por semana a medida que llegan
docker compose logs spark-batch            # resumen del batch (brotes por año, nulos)
```

Apagar: `docker compose down` (borra los datos de HDFS; con `up` se vuelven a cargar).

## Interfaces web (para las capturas del informe)

| Qué | URL |
|---|---|
| HDFS (Utilities → Browse the file system) | http://localhost:9870 |
| Spark master (workers y aplicaciones) | http://localhost:8080 |
| Spark UI del streaming (jobs, Structured Streaming) | http://localhost:4040 |
| Kafka UI (opcional) | http://localhost:8090 — levantar con `docker compose --profile ui up -d` |

Ver mensajes fluyendo en Kafka desde la terminal:

```bash
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic alertas-riesgo
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic casos-reportados --from-beginning --max-messages 5
docker exec -it kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092   # mensajes por tópico
```

Volver a reproducir el stream (por ejemplo, para grabar el video):

```bash
docker compose run --rm productor python3 productor.py --servidor kafka:9092 --desde 2026 --pausa 3
```

## Estructura del repositorio

| Ruta | Contenido |
|---|---|
| `docker-compose.yml` | Clúster completo |
| `docker/` | Config de HDFS, Dockerfile de Spark (con conector Kafka), scripts de inicialización |
| `ingesta/` | Parte A: extracción de las gacetas del MSP, clima, satélite y productor de Kafka (ver `ingesta/README.md`) |
| `data/` | CSV limpios de la parte A |
| `spark/variables.py` | Limpieza, unión, variables, canal endémico y regla de riesgo (compartido) |
| `spark/batch_variables.py` | Job batch sobre el histórico |
| `spark/streaming_alertas.py` | Pipeline de Structured Streaming |
| `dashboard/` | Parte C: dashboard en Django |
| `salida/` | Archivos que genera Spark para el dashboard (no se suben a Git) |

## Zonas de HDFS

| Ruta | Qué guarda |
|---|---|
| `/raw/*.csv` | CSV originales de la parte A |
| `/raw/stream/{casos,clima}` | Mensajes recibidos por Kafka (Parquet, tal como llegaron) |
| `/processed/variables` | Tabla de variables, Parquet particionado por `anio` y `semana_epi` |
| `/processed/canal_endemico` | Umbral de brote por provincia, enfermedad y semana epi |
| `/processed/referencias` | Percentil 90 de lluvia y agua por provincia |
| `/processed/alertas` | Alertas generadas por el streaming |
| `/processed/checkpoints` | Checkpoint del streaming |
| `/models/<enfermedad>` | Modelos de Spark MLlib (parte C) |

## Variables (`/processed/variables` y `salida/variables.csv`)

Una fila por provincia × semana epidemiológica × enfermedad.

| Variable | Descripción |
|---|---|
| `lluvia_lag1` … `lluvia_lag4` | Lluvia (mm) de 1, 2, 3 y 4 semanas antes |
| `lluvia_acum_4sem` | Lluvia acumulada de las 4 semanas anteriores |
| `pct_agua`, `pct_agua_lag2` | % del área provincial con agua estancada (Sentinel-1), actual y 2 semanas antes |
| `temp_media`, `humedad` | Temperatura media (°C) y humedad (%) de la semana |
| `temp_media_4sem`, `humedad_4sem` | Promedio de las últimas 4 semanas |
| `casos`, `casos_lag1` … `casos_lag4` | Casos de la semana y de las 4 anteriores |
| `casos_media_4sem` | Promedio de casos de las 4 semanas anteriores |
| `densidad` | Habitantes por km² |
| `media_hist`, `sd_hist`, `umbral` | Canal endémico: media + 2 DE de 2020–2024 |
| `brote` | 1 si `casos > umbral` en esa semana |
| `objetivo_brote_2a4sem` | 1 si hay brote en alguna de las semanas t+2, t+3 o t+4 (**etiqueta del modelo**) |

Notas de método:

- **Canal endémico:** media + 2 desviaciones estándar por provincia, enfermedad y semana epi, calculado
  **solo con 2020–2024** para no filtrar información del periodo de prueba. Como 5 años son pocos, cada
  semana usa también la anterior y la siguiente (15 valores).
- Los rezagos se calculan sobre un índice de semana continuo, así que cruzan de un año al siguiente.
- Valores imposibles (casos o lluvia negativos, humedad fuera de 0–100) se vuelven nulos; se eliminan
  duplicados por clave.

## Riesgo en el streaming

Por cada micro-lote (cada 10 s, máximo 300 mensajes) el streaming:

1. guarda los mensajes nuevos en `/raw/stream`;
2. recalcula las variables con lo que llegó por Kafka (la historia anterior al inicio del stream sale de `/raw`);
3. calcula `prob_brote` para las semanas que llegaron:
   - con el **modelo de la parte C** si existe `hdfs:///models/dengue` o `hdfs:///models/leptospirosis`;
   - si no existe, con una **regla de respaldo**: 60 % casos recientes frente al umbral endémico,
     25 % lluvia acumulada y 15 % agua estancada, normalizadas por provincia
     (en 2025–2026 da AUC ≈ 0,72 para ambas enfermedades);
4. asigna `nivel` (bajo < 0,33 ≤ medio < 0,66 ≤ alto) y `ranking` dentro de la semana y enfermedad;
5. publica en `alertas-riesgo`, guarda en `/processed/alertas` y actualiza `salida/alertas.csv` y
   `salida/ultima_semana.json`.

Mensaje en `alertas-riesgo` (clave = `provincia_cod`):

```json
{"provincia_cod": "09", "nombre": "Guayas", "anio": 2025, "semana_epi": 12, "semana_fin": "2025-03-22",
 "enfermedad": "dengue", "prob_brote": 0.81, "nivel": "alto", "ranking": 2, "casos": 310.0,
 "umbral": 254.3, "lluvia_acum_4sem": 412.5, "pct_agua": 1.9, "temp_media": 26.1, "humedad": 88.0,
 "densidad": 279.4, "modelo": "reglas", "generado_en": "2026-12-14T10:00:00"}
```

### Contrato con el modelo (parte C)

El streaming carga automáticamente un `PipelineModel` de Spark MLlib si está en
`hdfs://namenode:8020/models/dengue` y/o `/models/leptospirosis`:

- debe incluir su propio `VectorAssembler` con columnas de `spark/variables.py → VARIABLES_MODELO`
  (los nulos llegan como 0);
- debe producir la columna `probability` (Random Forest y GBT lo hacen);
- se guarda con `modelo.write().overwrite().save("hdfs://namenode:8020/models/dengue")`.

Para entrenar dentro del clúster:

```bash
docker exec -it spark-streaming spark-submit --master spark://spark-master:7077 \
  --py-files /opt/proyecto/spark/variables.py /opt/proyecto/<ruta>/entrenar.py
docker compose restart spark-streaming     # para que tome el modelo nuevo
```

## Problemas comunes

- **Un contenedor se cae por memoria (exit 137):** subir la RAM de Docker Desktop.
- **`spark-batch` termina con error:** `docker compose logs spark-batch`; normalmente HDFS no estaba
  listo. Se reintenta con `docker compose up -d`.
- **Empezar de cero:** `docker compose down && rm -rf salida && docker compose up -d`.
