"""Job batch: lee los CSV crudos de HDFS /raw, limpia, une, calcula variables y guarda Parquet en /processed.

    spark-submit batch_variables.py --hdfs hdfs://namenode:8020

Salidas (HDFS):
    /processed/variables       Parquet particionado por anio y semana_epi (entrada del modelo)
    /processed/canal_endemico  umbral de brote por provincia, enfermedad y semana epi
    /processed/referencias     percentil 90 de lluvia y agua por provincia (regla de respaldo)
Copia local opcional (--csv-local) para que la parte C trabaje sin HDFS.
"""
import argparse
import os
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import variables as V


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--hdfs", default="hdfs://namenode:8020", help="raíz del sistema de archivos")
    ap.add_argument("--csv-local", default=None, help="carpeta local donde dejar variables.csv")
    args = ap.parse_args()
    raiz = args.hdfs.rstrip("/")

    spark = SparkSession.builder.appName("pmd-batch-variables").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.shuffle.partitions", "8")
    inicio = time.time()

    def leer(nombre):
        return spark.read.csv(f"{raiz}/raw/{nombre}", header=True, inferSchema=False)

    casos = V.limpiar_casos(leer("casos.csv")).cache()
    clima = V.limpiar_clima(leer("clima.csv"))
    satelite = V.limpiar_satelite(leer("satelite.csv"))
    provincias = V.limpiar_provincias(leer("provincias.csv"))

    canal = V.canal_endemico(casos).cache()
    variables = V.construir_variables(casos, clima, satelite, provincias, canal).cache()
    refs = V.referencias_clima(variables)

    (variables.repartition("anio", "semana_epi")
     .write.mode("overwrite").partitionBy("anio", "semana_epi")
     .parquet(f"{raiz}/processed/variables"))
    canal.coalesce(1).write.mode("overwrite").parquet(f"{raiz}/processed/canal_endemico")
    refs.coalesce(1).write.mode("overwrite").parquet(f"{raiz}/processed/referencias")

    # Resumen para el informe
    print("\n=== Resumen del batch ===")
    print(f"Filas de variables: {variables.count()}")
    (variables.groupBy("enfermedad", "anio")
     .agg(F.sum("casos").alias("casos"), F.sum("brote").alias("semanas_brote"),
          F.count("*").alias("filas"))
     .orderBy("enfermedad", "anio").show(50, truncate=False))
    nulos = variables.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in V.VARIABLES_MODELO])
    print("Nulos por variable del modelo:")
    nulos.show(vertical=True)

    if args.csv_local:
        os.makedirs(args.csv_local, exist_ok=True)
        ruta = f"{args.csv_local.rstrip('/')}/variables.csv"
        variables.orderBy("provincia_cod", "enfermedad", "t").toPandas().to_csv(ruta, index=False)
        print(f"Copia local: {ruta}")

    print(f"Listo en {time.time() - inicio:.0f} s")
    spark.stop()


if __name__ == "__main__":
    main()
