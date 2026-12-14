"""Lógica compartida por el job batch y el streaming: limpieza, unión y cálculo de variables.

Unidad: provincia x semana epidemiológica x enfermedad.
"""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

CLAVE = ["provincia_cod", "anio", "semana_epi"]
ANIOS_ENTRENAMIENTO = (2020, 2024)          # el canal endémico solo usa estos años (sin fuga de datos)
REZAGOS = [1, 2, 3, 4]
HORIZONTE = [2, 3, 4]                       # el objetivo mira 2 a 4 semanas adelante

# Columnas que entran al modelo (contrato con la parte C).
VARIABLES_MODELO = (
    [f"lluvia_lag{k}" for k in REZAGOS]
    + ["lluvia_acum_4sem", "pct_agua", "pct_agua_lag2", "temp_media", "humedad",
       "temp_media_4sem", "humedad_4sem"]
    + [f"casos_lag{k}" for k in REZAGOS]
    + ["casos", "casos_media_4sem", "densidad", "semana_epi"]
)


# ---------------------------------------------------------------- limpieza

def _cod(col):
    """'1', '01', 1 -> '01'."""
    return F.lpad(F.col(col).cast("int").cast("string"), 2, "0")


def _indice_semana(col_fecha):
    """Número de semana continuo (sirve para ordenar y para rezagos entre años)."""
    return F.floor(F.datediff(F.to_date(col_fecha), F.lit("2019-12-28")) / 7).cast("int")


def limpiar_casos(df: DataFrame) -> DataFrame:
    return (df
            .withColumn("provincia_cod", _cod("provincia_cod"))
            .withColumn("anio", F.col("anio").cast("int"))
            .withColumn("semana_epi", F.col("semana_epi").cast("int"))
            .withColumn("enfermedad", F.lower(F.trim("enfermedad")))
            .withColumn("casos", F.col("casos").cast("double"))
            .withColumn("casos", F.when(F.col("casos") < 0, None).otherwise(F.col("casos")))
            .withColumn("estimado", F.coalesce(F.col("estimado").cast("int"), F.lit(0)))
            .withColumn("t", _indice_semana("semana_fin"))
            .filter(F.col("provincia_cod").between("01", "24"))
            .filter(F.col("semana_epi").between(1, 53))
            .filter(F.col("enfermedad").isin("dengue", "leptospirosis"))
            .dropDuplicates(CLAVE + ["enfermedad"])
            .select(*CLAVE, "enfermedad", "t", "semana_fin", "casos", "estimado"))


def limpiar_clima(df: DataFrame) -> DataFrame:
    return (df
            .withColumn("provincia_cod", _cod("provincia_cod"))
            .withColumn("anio", F.col("anio").cast("int"))
            .withColumn("semana_epi", F.col("semana_epi").cast("int"))
            .withColumn("lluvia_mm", F.col("lluvia_mm").cast("double"))
            .withColumn("temp_media", F.col("temp_media").cast("double"))
            .withColumn("humedad", F.col("humedad").cast("double"))
            # valores físicamente imposibles -> nulos
            .withColumn("lluvia_mm", F.when(F.col("lluvia_mm") < 0, None).otherwise(F.col("lluvia_mm")))
            .withColumn("humedad", F.when(~F.col("humedad").between(0, 100), None).otherwise(F.col("humedad")))
            .dropDuplicates(CLAVE)
            .select(*CLAVE, "lluvia_mm", "temp_media", "humedad"))


def limpiar_satelite(df: DataFrame) -> DataFrame:
    return (df
            .withColumn("provincia_cod", _cod("provincia_cod"))
            .withColumn("anio", F.col("anio").cast("int"))
            .withColumn("semana_epi", F.col("semana_epi").cast("int"))
            .withColumn("pct_agua", F.col("pct_agua").cast("double"))
            .dropDuplicates(CLAVE)
            .select(*CLAVE, "pct_agua"))


def limpiar_provincias(df: DataFrame) -> DataFrame:
    return (df
            .withColumn("provincia_cod", _cod("provincia_cod"))
            .select("provincia_cod", "nombre",
                    F.col("poblacion").cast("long").alias("poblacion"),
                    F.col("densidad").cast("double").alias("densidad")))


# ---------------------------------------------------------------- canal endémico

def canal_endemico(casos: DataFrame) -> DataFrame:
    """Umbral = media + 2 desviaciones estándar de 2020–2024, por provincia, enfermedad y semana epi.

    Para que 5 años alcancen, cada semana usa también la anterior y la siguiente (ventana de 3 semanas,
    15 valores). Devuelve provincia_cod, enfermedad, semana_epi, media_hist, sd_hist, umbral.
    """
    ini, fin = ANIOS_ENTRENAMIENTO
    hist = casos.filter(F.col("anio").between(ini, fin)).filter(F.col("casos").isNotNull())
    vecinas = (hist
               .withColumn("desplaz", F.explode(F.array(F.lit(-1), F.lit(0), F.lit(1))))
               .withColumn("semana_epi", F.col("semana_epi") + F.col("desplaz"))
               .filter(F.col("semana_epi").between(1, 53)))
    return (vecinas.groupBy("provincia_cod", "enfermedad", "semana_epi")
            .agg(F.avg("casos").alias("media_hist"),
                 F.coalesce(F.stddev_samp("casos"), F.lit(0.0)).alias("sd_hist"))
            .withColumn("umbral", F.col("media_hist") + 2 * F.col("sd_hist")))


def referencias_clima(variables: DataFrame) -> DataFrame:
    """Percentil 90 por provincia de la lluvia acumulada y del % de agua (solo 2020–2024).

    Lo usa la regla de riesgo de respaldo cuando todavía no hay modelo entrenado en /models.
    """
    ini, fin = ANIOS_ENTRENAMIENTO
    return (variables.filter(F.col("anio").between(ini, fin))
            .groupBy("provincia_cod")
            .agg(F.expr("percentile_approx(lluvia_acum_4sem, 0.9)").alias("lluvia_p90"),
                 F.expr("percentile_approx(pct_agua, 0.9)").alias("agua_p90")))


# ---------------------------------------------------------------- variables

def construir_variables(casos, clima, satelite, provincias, canal) -> DataFrame:
    """Une las 4 fuentes y calcula rezagos, promedios móviles, brote y objetivo.

    Todas las entradas ya deben venir limpias (funciones limpiar_*).
    """
    # Calendario de semanas para unir clima/satélite aunque falte alguna semana de casos.
    base = (casos
            .join(clima, CLAVE, "left")
            .join(satelite, CLAVE, "left")
            .join(F.broadcast(provincias), "provincia_cod", "left")
            .join(F.broadcast(canal), ["provincia_cod", "enfermedad", "semana_epi"], "left"))

    w = Window.partitionBy("provincia_cod", "enfermedad").orderBy("t")
    w_prev4 = w.rowsBetween(-4, -1)          # las 4 semanas anteriores (sin incluir la actual)
    w_ult4 = w.rowsBetween(-3, 0)            # la actual y las 3 anteriores

    df = base
    for k in REZAGOS:
        df = (df.withColumn(f"lluvia_lag{k}", F.lag("lluvia_mm", k).over(w))
                .withColumn(f"casos_lag{k}", F.lag("casos", k).over(w)))
    df = (df
          .withColumn("lluvia_acum_4sem", F.sum("lluvia_mm").over(w_prev4))
          .withColumn("pct_agua_lag2", F.lag("pct_agua", 2).over(w))
          .withColumn("temp_media_4sem", F.avg("temp_media").over(w_ult4))
          .withColumn("humedad_4sem", F.avg("humedad").over(w_ult4))
          .withColumn("casos_media_4sem", F.avg("casos").over(w_prev4)))

    # Brote en la semana actual y objetivo: ¿habrá brote en t+2, t+3 o t+4?
    df = df.withColumn("brote", (F.col("casos") > F.col("umbral")).cast("int"))
    futuros = [F.lead("brote", h).over(w) for h in HORIZONTE]
    df = df.withColumn("objetivo_brote_2a4sem", F.greatest(*futuros))

    return df.select(
        "provincia_cod", "nombre", "anio", "semana_epi", "semana_fin", "t", "enfermedad",
        "casos", "estimado", "lluvia_mm", *[f"lluvia_lag{k}" for k in REZAGOS], "lluvia_acum_4sem",
        "pct_agua", "pct_agua_lag2", "temp_media", "humedad", "temp_media_4sem", "humedad_4sem",
        *[f"casos_lag{k}" for k in REZAGOS], "casos_media_4sem",
        "poblacion", "densidad", "media_hist", "sd_hist", "umbral", "brote", "objetivo_brote_2a4sem",
    )


# ---------------------------------------------------------------- riesgo

def nivel_riesgo(col_prob):
    return (F.when(col_prob >= 0.66, "alto")
             .when(col_prob >= 0.33, "medio")
             .otherwise("bajo"))


def riesgo_por_reglas(df: DataFrame, refs: DataFrame) -> DataFrame:
    """Puntaje 0–1 de respaldo (mientras no exista un modelo en /models).

    60 % casos recientes frente al umbral endémico, 25 % lluvia acumulada y 15 % agua estancada,
    cada parte normalizada contra la propia provincia.
    """
    def tope(c):
        return F.least(F.lit(1.0), F.greatest(F.lit(0.0), c))

    df = df.join(F.broadcast(refs), "provincia_cod", "left")
    casos_rec = F.greatest(F.coalesce(F.col("casos"), F.lit(0.0)), F.coalesce(F.col("casos_media_4sem"), F.lit(0.0)))
    s_casos = tope(casos_rec / F.greatest(F.col("umbral"), F.lit(1.0)))
    s_lluvia = tope(F.coalesce(F.col("lluvia_acum_4sem"), F.lit(0.0)) / F.greatest(F.col("lluvia_p90"), F.lit(1.0)))
    s_agua = tope(F.coalesce(F.col("pct_agua"), F.lit(0.0)) / F.greatest(F.col("agua_p90"), F.lit(0.01)))
    return (df.withColumn("prob_brote", F.round(0.6 * s_casos + 0.25 * s_lluvia + 0.15 * s_agua, 4))
              .drop("lluvia_p90", "agua_p90"))
