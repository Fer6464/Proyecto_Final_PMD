"""Entrenamiento de Random Forest en Spark MLlib para alertas de brotes (2 a 4 semanas).

    spark-submit --py-files /opt/proyecto/spark/variables.py \
        /opt/proyecto/spark/entrenar_modelos.py \
        --hdfs hdfs://namenode:8020 --salida-local /opt/proyecto/salida

Lee /processed/variables en HDFS, entrena un PipelineModel (VectorAssembler + RandomForestClassifier)
por enfermedad (dengue y leptospirosis) con partición temporal y lo guarda en /models/<enfermedad>
para que streaming_alertas.py lo cargue automáticamente.
"""
import argparse
import datetime as dt
import json
import os
import sys

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import variables as V

ENFERMEDADES = ["dengue", "leptospirosis"]
COL_OBJETIVO = "objetivo_brote_2a4sem"


def agregar_pesos_clase(df_train):
    """Balancea clases en entrenamiento mediante weightCol (solo usado en fit)."""
    conteos = {
        int(row[COL_OBJETIVO]): row["count"]
        for row in df_train.groupBy(COL_OBJETIVO).count().collect()
    }
    n_neg = conteos.get(0, 0)
    n_pos = conteos.get(1, 0)
    total = n_neg + n_pos

    if n_neg == 0 or n_pos == 0:
        raise ValueError(
            f"Se requieren ambas clases (0 y 1) en entrenamiento; conteos actuales: {conteos}"
        )

    peso_0 = total / (2.0 * n_neg)
    peso_1 = total / (2.0 * n_pos)

    df_pesado = df_train.withColumn(
        "peso_clase",
        F.when(F.col(COL_OBJETIVO) == 1.0, F.lit(peso_1)).otherwise(F.lit(peso_0)),
    )
    return df_pesado, conteos


def construir_pipeline(num_trees, max_depth, min_instances, seed):
    assembler = VectorAssembler(
        inputCols=list(V.VARIABLES_MODELO),
        outputCol="features",
        handleInvalid="keep",
    )
    rf = RandomForestClassifier(
        featuresCol="features",
        labelCol=COL_OBJETIVO,
        weightCol="peso_clase",
        numTrees=num_trees,
        maxDepth=max_depth,
        minInstancesPerNode=min_instances,
        featureSubsetStrategy="sqrt",
        seed=seed,
    )
    return Pipeline(stages=[assembler, rf])


def evaluar_modelo(predicciones, modelo, enf):
    eval_roc = BinaryClassificationEvaluator(
        labelCol=COL_OBJETIVO,
        rawPredictionCol="rawPrediction",
        metricName="areaUnderROC",
    )
    eval_pr = BinaryClassificationEvaluator(
        labelCol=COL_OBJETIVO,
        rawPredictionCol="rawPrediction",
        metricName="areaUnderPR",
    )

    auc_roc = float(eval_roc.evaluate(predicciones))
    auc_pr = float(eval_pr.evaluate(predicciones))

    m = predicciones.agg(
        F.sum(F.when((F.col(COL_OBJETIVO) == 1) & (F.col("prediction") == 1), 1).otherwise(0)).alias("tp"),
        F.sum(F.when((F.col(COL_OBJETIVO) == 0) & (F.col("prediction") == 1), 1).otherwise(0)).alias("fp"),
        F.sum(F.when((F.col(COL_OBJETIVO) == 0) & (F.col("prediction") == 0), 1).otherwise(0)).alias("tn"),
        F.sum(F.when((F.col(COL_OBJETIVO) == 1) & (F.col("prediction") == 0), 1).otherwise(0)).alias("fn"),
    ).first()

    tp, fp, tn, fn = int(m["tp"]), int(m["fp"]), int(m["tn"]), int(m["fn"])
    precision = tp / (tp + fp) if (tp + fp) > 0 else 0.0
    recall = tp / (tp + fn) if (tp + fn) > 0 else 0.0
    f1 = (2 * precision * recall / (precision + recall)) if (precision + recall) > 0 else 0.0

    rf_model = modelo.stages[-1]
    importancias = sorted(
        zip(V.VARIABLES_MODELO, [round(float(x), 4) for x in rf_model.featureImportances.toArray()]),
        key=lambda x: x[1],
        reverse=True,
    )

    print(
        f"[eval {enf}] AUC-ROC={auc_roc:.4f} | AUC-PR={auc_pr:.4f} | "
        f"Prec={precision:.4f} | Rec={recall:.4f} | F1={f1:.4f} | "
        f"TP={tp} FP={fp} TN={tn} FN={fn}",
        flush=True,
    )
    print(f"[eval {enf}] Top 5 features: {importancias[:5]}", flush=True)

    return {
        "auc_roc": round(auc_roc, 4),
        "auc_pr": round(auc_pr, 4),
        "precision": round(precision, 4),
        "recall": round(recall, 4),
        "f1": round(f1, 4),
        "matriz_confusion": {"tp": tp, "fp": fp, "tn": tn, "fn": fn},
        "importancia_variables": dict(importancias),
    }


def verificar_contrato_streaming(ruta_modelo, df_muestra, enf):
    """Simula exactamente la inferencia de streaming_alertas.py (sin label ni weightCol)."""
    modelo_cargado = PipelineModel.load(ruta_modelo)
    entrada = df_muestra.select(*V.VARIABLES_MODELO).limit(5).na.fill(0.0, subset=V.VARIABLES_MODELO)
    salida = (
        modelo_cargado.transform(entrada)
        .withColumn("prob_brote", F.round(vector_to_array("probability")[1], 4))
    )
    probs = [r["prob_brote"] for r in salida.select("prob_brote").collect()]
    if not probs or any(p is None for p in probs):
        raise RuntimeError(f"Verificación fallida para {enf}: prob_brote devolvió nulos ({probs})")
    print(f"[ok {enf}] Verificación de contrato superada (muestra prob_brote={probs[:3]})", flush=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--hdfs", default="hdfs://namenode:8020")
    ap.add_argument("--anio-corte", type=int, default=2024, help="Último año incluido en entrenamiento")
    ap.add_argument("--num-trees", type=int, default=100)
    ap.add_argument("--max-depth", type=int, default=8)
    ap.add_argument("--min-instances", type=int, default=5)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--salida-local", default="/opt/proyecto/salida")
    args = ap.parse_args()

    raiz = args.hdfs.rstrip("/")
    ruta_vars = f"{raiz}/processed/variables"

    spark = SparkSession.builder.appName("pmd-train-random-forest").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.shuffle.partitions", "8")

    print(f"[train] Leyendo {ruta_vars}", flush=True)
    df = spark.read.parquet(ruta_vars)

    requeridas = list(V.VARIABLES_MODELO) + [COL_OBJETIVO, "enfermedad", "anio"]
    faltantes = [c for c in requeridas if c not in df.columns]
    if faltantes:
        print(f"[error] Faltan columnas en {ruta_vars}: {faltantes}", file=sys.stderr, flush=True)
        spark.stop()
        sys.exit(1)

    df_base = (
        df.filter(F.col(COL_OBJETIVO).isNotNull())
        .withColumn(COL_OBJETIVO, F.col(COL_OBJETIVO).cast("double"))
        .withColumn("enfermedad", F.lower(F.trim(F.col("enfermedad"))))
        .na.fill(0.0, subset=list(V.VARIABLES_MODELO))
        .cache()
    )

    resumen = {
        "algoritmo": "RandomForestClassifier",
        "anio_corte_train": args.anio_corte,
        "hiperparametros": {
            "numTrees": args.num_trees,
            "maxDepth": args.max_depth,
            "minInstancesPerNode": args.min_instances,
            "seed": args.seed,
        },
        "variables": list(V.VARIABLES_MODELO),
        "entrenado_en": dt.datetime.now().isoformat(timespec="seconds"),
        "modelos": {},
    }

    for enf in ENFERMEDADES:
        sub = df_base.filter(F.col("enfermedad") == enf)
        df_train = sub.filter(F.col("anio") <= args.anio_corte)
        df_test = sub.filter(F.col("anio") > args.anio_corte)

        n_train = df_train.count()
        n_test = df_test.count()
        print(f"\n[train {enf}] train (<= {args.anio_corte})={n_train} | test (> {args.anio_corte})={n_test}", flush=True)

        if n_train == 0:
            print(f"[warn {enf}] Sin datos de entrenamiento; se omite.", flush=True)
            continue

        df_train_pesado, conteos = agregar_pesos_clase(df_train)
        print(f"[train {enf}] Distribución de clases en train: {conteos}", flush=True)

        pipeline = construir_pipeline(
            num_trees=args.num_trees,
            max_depth=args.max_depth,
            min_instances=args.min_instances,
            seed=args.seed,
        )
        modelo = pipeline.fit(df_train_pesado)

        metricas = {}
        if n_test > 0:
            pred_test = modelo.transform(df_test)
            metricas = evaluar_modelo(pred_test, modelo, enf)

        ruta_modelo = f"{raiz}/models/{enf}"
        modelo.write().overwrite().save(ruta_modelo)
        print(f"[train {enf}] Guardado en {ruta_modelo}", flush=True)

        verificar_contrato_streaming(ruta_modelo, df_test if n_test > 0 else df_train, enf)

        resumen["modelos"][enf] = {
            "ruta_hdfs": ruta_modelo,
            "filas_train": n_train,
            "filas_test": n_test,
            "distribucion_train": conteos,
            "metricas_test": metricas,
        }

    if args.salida_local:
        os.makedirs(args.salida_local, exist_ok=True)
        ruta_json = os.path.join(args.salida_local, "metricas_modelos.json")
        with open(ruta_json, "w", encoding="utf-8") as f:
            json.dump(resumen, f, indent=2, ensure_ascii=False)
        print(f"\n[train] Métricas guardadas en {ruta_json}", flush=True)

    df_base.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()