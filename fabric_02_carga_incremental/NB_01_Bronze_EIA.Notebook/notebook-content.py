# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "e95ecb9b-bb84-4b87-ad15-8c03521bb2eb",
# META       "default_lakehouse_name": "LH_Historico_Combustible",
# META       "default_lakehouse_workspace_id": "a5fefa16-2903-43f4-9f3e-8daaa5fabf7b",
# META       "known_lakehouses": [
# META         {
# META           "id": "e95ecb9b-bb84-4b87-ad15-8c03521bb2eb"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# NB_01_Bronze_EIA · Aterriza el JSON crudo de la EIA en una tabla Delta Bronze.
# Bronze como tabla es una adaptación propia.

from pyspark.sql import functions as F

LAKEHOUSE = "LH_Historico_Combustible"
RUTA_BRONZE = "Files/bronze/eia"
TABLA_BRONZE = "bronze.precios_eia_raw"

contexto = notebookutils.runtime.context
assert contexto.get("defaultLakehouseName") == LAKEHOUSE, (
    f"Vincula {LAKEHOUSE} como Lakehouse predeterminado."
)
if not notebookutils.fs.exists(RUTA_BRONZE):
    raise FileNotFoundError(f"No existe {RUTA_BRONZE}. Ejecuta antes la copia del pipeline.")

spark.sql("CREATE SCHEMA IF NOT EXISTS bronze")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Leer los JSON y quedarse solo con los nuevos
crudo = (
    spark.read
    .option("recursiveFileLookup", "true")   # entra en las subcarpetas yyyy/MM/dd
    .option("multiLine", "true")             # cada archivo es un único documento JSON
    .json(RUTA_BRONZE)
    .select(
        "response",
        F.col("_metadata.file_path").alias("_archivo_origen"),
        F.col("_metadata.file_modification_time").alias("_fecha_archivo_utc"),
    )
)

if spark.catalog.tableExists(TABLA_BRONZE):
    ya_cargados = spark.table(TABLA_BRONZE).select("_archivo_origen").distinct()
    crudo = crudo.join(ya_cargados, "_archivo_origen", "left_anti")

crudo = crudo.cache()
archivos_nuevos = crudo.count()
print(f"Archivos nuevos por cargar: {archivos_nuevos}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Control de completitud
control = crudo.select(
    "_archivo_origen",
    F.col("response.total").cast("int").alias("total_segun_api"),
    F.size("response.data").alias("filas_recibidas"),
)
control.show(truncate=False)

incompletos = control.where(F.col("filas_recibidas") < F.col("total_segun_api")).count()
if incompletos:
    raise ValueError(
        f"{incompletos} archivo(s) traen menos filas de las que informa la API. "
        "Revisa el parámetro length o la paginación."
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # Aplanar y escribir en Bronze

# CELL ********************

filas = (
    crudo
    .select("_archivo_origen", "_fecha_archivo_utc", F.explode("response.data").alias("r"))
    .select(
        F.col("r.period").cast("string").alias("period"),
        F.col("r.series").alias("series"),
        F.col("r.`series-description`").alias("series_description"),
        F.col("r.duoarea").alias("duoarea"),
        F.col("r.`area-name`").alias("area_name"),
        F.col("r.product").alias("product"),
        F.col("r.`product-name`").alias("product_name"),
        F.col("r.process").alias("process"),
        F.col("r.`process-name`").alias("process_name"),
        F.col("r.value").cast("string").alias("value"),
        F.col("r.units").alias("units"),
        "_archivo_origen",
        "_fecha_archivo_utc",
    )
    .withColumn("_fecha_carga_utc", F.current_timestamp())
)

filas_nuevas = filas.count()
if filas_nuevas:
    filas.write.format("delta").mode("append").saveAsTable(TABLA_BRONZE)
print(f"Filas agregadas a {TABLA_BRONZE}: {filas_nuevas}")
crudo.unpersist()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.table(TABLA_BRONZE).groupBy("_archivo_origen").agg(
    F.count("*").alias("filas"),
    F.max("_fecha_carga_utc").alias("cargado_en_utc"),
).orderBy(F.col("cargado_en_utc").desc()).show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
