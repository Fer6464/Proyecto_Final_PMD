"""Spark Structured Streaming: Kafka (casos-reportados, clima) -> riesgo de brote -> Kafka (alertas-riesgo).

    spark-submit streaming_alertas.py --hdfs hdfs://namenode:8020 --kafka kafka:9092

Cada micro-lote (cada --cada segundos):
  1. Lee los mensajes nuevos de los dos tópicos y los guarda en HDFS /raw/stream (zona cruda).
  2. Recalcula las variables (rezagos de lluvia y casos, agua, clima, densidad) con lo que ha llegado por
     Kafka; la historia anterior al arranque del stream sale de /raw (CSV cargados al inicio).
  3. Calcula la probabilidad de brote en 2–4 semanas para las semanas que llegaron en el lote:
       - con el modelo de Spark MLlib en /models/<enfermedad> si la parte C ya lo guardó;
       - si no, con una regla de respaldo (casos vs. canal endémico, lluvia y agua).
  4. Publica una alerta por provincia y enfermedad en el tópico alertas-riesgo, la guarda en
     HDFS /processed/alertas y actualiza salida/alertas.csv para el dashboard.
"""
import argparse
import datetime as dt
import json
import os

from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

import variables as V

ESQUEMA_MENSAJE = T.StructType([
    T.StructField("provincia_cod", T.StringType()),
    T.StructField("anio", T.IntegerType()),
    T.StructField("semana_epi", T.IntegerType()),
    T.StructField("semana_fin", T.StringType()),
    # casos-reportados
    T.StructField("enfermedad", T.StringType()),
    T.StructField("casos", T.DoubleType()),
    T.StructField("estimado", T.IntegerType()),
    T.StructField("fecha_corte", T.StringType()),
    # clima
    T.StructField("lluvia_mm", T.DoubleType()),
    T.StructField("temp_media", T.DoubleType()),
    T.StructField("humedad", T.DoubleType()),
])

COLUMNAS_ALERTA = [
    "provincia_cod", "nombre", "anio", "semana_epi", "semana_fin", "enfermedad",
    "prob_brote", "nivel", "ranking", "casos", "umbral", "lluvia_acum_4sem", "pct_agua",
    "temp_media", "humedad", "densidad", "modelo", "generado_en",
]


class Procesador:
    def __init__(self, spark, raiz, kafka, salida_local):
        self.spark = spark
        self.raiz = raiz
        self.kafka = kafka
        self.salida_local = salida_local
        self.modelos = {}

        def leer(nombre):
            return spark.read.csv(f"{raiz}/raw/{nombre}", header=True)

        # Tablas estáticas (no cambian semana a semana) y la historia previa al stream.
        self.satelite = V.limpiar_satelite(leer("satelite.csv")).cache()
        self.provincias = V.limpiar_provincias(leer("provincias.csv")).cache()
        self.casos_hist = V.limpiar_casos(leer("casos.csv")).cache()
        self.clima_hist = V.limpiar_clima(leer("clima.csv")).join(
            self.casos_hist.select(*V.CLAVE, "t").dropDuplicates(V.CLAVE), V.CLAVE).cache()
        self.canal = spark.read.parquet(f"{raiz}/processed/canal_endemico").cache()
        self.refs = spark.read.parquet(f"{raiz}/processed/referencias").cache()

    # ---------------------------------------------------------- modelos
    def _existe(self, ruta):
        jvm = self.spark._jvm
        conf = self.spark._jsc.hadoopConfiguration()
        p = jvm.org.apache.hadoop.fs.Path(ruta)
        return p.getFileSystem(conf).exists(p)

    def modelo(self, enfermedad):
        if enfermedad not in self.modelos:
            ruta = f"{self.raiz}/models/{enfermedad}"
            if self._existe(f"{ruta}/metadata"):
                try:
                    self.modelos[enfermedad] = PipelineModel.load(ruta)
                    print(f"[modelo] cargado {ruta}", flush=True)
                except Exception as e:  # noqa: BLE001
                    print(f"[modelo] no se pudo cargar {ruta}: {e}", flush=True)
        return self.modelos.get(enfermedad)

    def puntuar(self, df):
        partes = []
        for enf in ["dengue", "leptospirosis"]:
            sub = df.filter(F.col("enfermedad") == enf)
            m = self.modelo(enf)
            if m is not None:
                try:
                    entrada = sub.na.fill(0.0, subset=V.VARIABLES_MODELO)
                    pred = m.transform(entrada)
                    pred = (pred.withColumn("prob_brote", F.round(vector_to_array("probability")[1], 4))
                                .withColumn("modelo", F.lit(f"mllib:/models/{enf}")))
                    partes.append(pred.select(*df.columns, "prob_brote", "modelo"))
                    continue
                except Exception as e:  # noqa: BLE001
                    print(f"[modelo] falló {enf}, uso la regla: {e}", flush=True)
                    self.modelos.pop(enf, None)
            partes.append(V.riesgo_por_reglas(sub, self.refs).withColumn("modelo", F.lit("reglas")))
        out = partes[0].unionByName(partes[1])
        w = Window.partitionBy("anio", "semana_epi", "enfermedad").orderBy(F.desc("prob_brote"))
        return (out.withColumn("nivel", V.nivel_riesgo(F.col("prob_brote")))
                   .withColumn("ranking", F.row_number().over(w)))

    # ---------------------------------------------------------- historia
    def _ultimos(self, df, clave):
        w = Window.partitionBy(*clave).orderBy(F.desc("_offset"))
        return df.withColumn("_n", F.row_number().over(w)).filter("_n = 1").drop("_n", "_offset")

    def historia(self):
        """Lo llegado por Kafka + la historia de /raw anterior a la primera semana del stream."""
        s_casos = self._ultimos(self.spark.read.parquet(f"{self.raiz}/raw/stream/casos"),
                                V.CLAVE + ["enfermedad"])
        s_casos = V.limpiar_casos(s_casos)
        t0 = s_casos.agg(F.min("t")).first()[0]
        casos = self.casos_hist.filter(F.col("t") < t0).unionByName(s_casos)

        ruta_clima = f"{self.raiz}/raw/stream/clima"
        clima_prev = self.clima_hist.filter(F.col("t") < t0).drop("t")
        if self._existe(ruta_clima):
            s_clima = V.limpiar_clima(self._ultimos(self.spark.read.parquet(ruta_clima), V.CLAVE))
            clima = clima_prev.unionByName(s_clima)
        else:
            clima = clima_prev
        return casos, clima

    # ---------------------------------------------------------- micro-lote
    def __call__(self, lote, batch_id):
        lote = lote.cache()
        n = lote.count()
        if n == 0:
            return
        ahora = dt.datetime.now().isoformat(timespec="seconds")

        casos_n = lote.filter(F.col("topic") == "casos-reportados")
        clima_n = lote.filter(F.col("topic") == "clima")
        cols_casos = ["provincia_cod", "anio", "semana_epi", "semana_fin", "enfermedad", "casos",
                      "estimado", "fecha_corte", "_offset"]
        cols_clima = ["provincia_cod", "anio", "semana_epi", "semana_fin", "lluvia_mm", "temp_media",
                      "humedad", "_offset"]
        if casos_n.take(1):
            casos_n.select(cols_casos).write.mode("append").parquet(f"{self.raiz}/raw/stream/casos")
        if clima_n.take(1):
            clima_n.select(cols_clima).write.mode("append").parquet(f"{self.raiz}/raw/stream/clima")
        if not self._existe(f"{self.raiz}/raw/stream/casos"):
            print(f"[lote {batch_id}] {n} mensajes de clima; esperando casos", flush=True)
            lote.unpersist()
            return

        semanas = lote.select("anio", "semana_epi").dropDuplicates()
        casos, clima = self.historia()
        variables = V.construir_variables(casos, clima, self.satelite, self.provincias, self.canal)
        actuales = variables.join(F.broadcast(semanas), ["anio", "semana_epi"])

        alertas = (self.puntuar(actuales)
                   .withColumn("generado_en", F.lit(ahora))
                   .select(*COLUMNAS_ALERTA)
                   .cache())

        if self.kafka:
            (alertas.select(F.col("provincia_cod").alias("key"),
                            F.to_json(F.struct(*COLUMNAS_ALERTA)).alias("value"))
             .write.format("kafka")
             .option("kafka.bootstrap.servers", self.kafka)
             .option("topic", "alertas-riesgo")
             .save())

        alertas.write.mode("append").partitionBy("anio").parquet(f"{self.raiz}/processed/alertas")

        filas = alertas.orderBy("anio", "semana_epi", "enfermedad", "ranking").toPandas()
        self._guardar_local(filas)

        resumen = filas.groupby(["anio", "semana_epi"]).agg(alto=("nivel", lambda s: (s == "alto").sum()))
        for (a, s), r in resumen.iterrows():
            top = filas[(filas.anio == a) & (filas.semana_epi == s) & (filas.enfermedad == "dengue")].head(3)
            print(f"[lote {batch_id}] SE {s:02d}/{a}: {int(r.alto)} alertas altas | top dengue: "
                  + ", ".join(f"{x.nombre} {x.prob_brote:.2f}" for x in top.itertuples()), flush=True)
        alertas.unpersist()
        lote.unpersist()

    def _guardar_local(self, filas):
        if not self.salida_local:
            return
        import pandas as pd
        os.makedirs(self.salida_local, exist_ok=True)
        ruta = os.path.join(self.salida_local, "alertas.csv")
        if os.path.exists(ruta):
            previas = pd.read_csv(ruta, dtype={"provincia_cod": str})
            filas = pd.concat([previas, filas], ignore_index=True)
        clave = ["provincia_cod", "anio", "semana_epi", "enfermedad"]
        filas = filas.drop_duplicates(clave, keep="last").sort_values(
            ["anio", "semana_epi", "enfermedad", "ranking"])
        filas.to_csv(ruta + ".tmp", index=False)
        os.replace(ruta + ".tmp", ruta)
        ultima = filas[["anio", "semana_epi"]].drop_duplicates().iloc[-1]
        with open(os.path.join(self.salida_local, "ultima_semana.json"), "w") as f:
            json.dump({"anio": int(ultima.anio), "semana_epi": int(ultima.semana_epi),
                       "actualizado": dt.datetime.now().isoformat(timespec="seconds")}, f)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--hdfs", default="hdfs://namenode:8020")
    ap.add_argument("--kafka", default="kafka:9092")
    ap.add_argument("--cada", default="10 seconds", help="intervalo del trigger")
    ap.add_argument("--max-mensajes", type=int, default=300, help="mensajes máximos por micro-lote")
    ap.add_argument("--salida-local", default="/opt/proyecto/salida")
    args = ap.parse_args()
    raiz = args.hdfs.rstrip("/")

    spark = SparkSession.builder.appName("pmd-streaming-alertas").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.shuffle.partitions", "8")

    procesador = Procesador(spark, raiz, args.kafka, args.salida_local)

    mensajes = (spark.readStream.format("kafka")
                .option("kafka.bootstrap.servers", args.kafka)
                .option("subscribe", "casos-reportados,clima")
                .option("startingOffsets", "earliest")
                .option("maxOffsetsPerTrigger", args.max_mensajes)
                .option("failOnDataLoss", "false")
                .load()
                .select("topic",
                        (F.col("partition") * 10**12 + F.col("offset")).alias("_offset"),
                        F.from_json(F.col("value").cast("string"), ESQUEMA_MENSAJE).alias("m"))
                .select("topic", "_offset", "m.*"))

    consulta = (mensajes.writeStream
                .foreachBatch(procesador)
                .option("checkpointLocation", f"{raiz}/processed/checkpoints/alertas")
                .trigger(processingTime=args.cada)
                .start())
    print("Streaming iniciado: casos-reportados + clima -> alertas-riesgo", flush=True)
    consulta.awaitTermination()


if __name__ == "__main__":
    main()
