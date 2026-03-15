import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as _sum, avg, count, lower, trim, when, round, abs

# ===============================
# Configuración Hadoop Windows
# ===============================
os.environ["HADOOP_HOME"] = "C:\\hadoop"
os.environ["PATH"] += ";C:\\hadoop\\bin"

# ===============================
# 1 Crear sesión Spark
# ===============================
spark = SparkSession.builder \
    .appName("ETL_Concesionario") \
    .master("local[*]") \
    .getOrCreate()

# ===============================
# 2 EXTRACT
# ===============================
df = spark.read \
    .option("header", True) \
    .option("inferSchema", True) \
    .csv("concesionario_sucio.csv")

print("Datos originales")
df.show(50, False)

# ===============================
# LIMPIEZA DE DATOS
# ===============================

df2 = df \
    .withColumn("precio", col("precio").cast("double")) \
    .withColumn("anio", col("anio").cast("int")) \
    .withColumn("cliente", trim(lower(col("cliente")))) \
    .withColumn("vehiculo", trim(lower(col("vehiculo")))) \
    .withColumn("marca", trim(lower(col("marca")))) \
    .withColumn("concesionario", trim(lower(col("concesionario"))))

# corregir errores comunes de marca
df2 = df2.withColumn(
    "marca",
    when(col("marca") == "hnda", "honda")
    .when(col("marca") == "toytoa", "toyota")
    .when(col("marca") == "toyta", "toyota")
    .otherwise(col("marca"))
)

# normalizar nombres de concesionarios
df2 = df2.withColumn(
    "concesionario",
    when(col("concesionario").like("%sur%"), "sur")
    .when(col("concesionario").like("%norte%"), "norte")
    .when(col("concesionario").like("%oriental%"), "oriental")
    .when(col("concesionario").like("%central%"), "central")
    .when(col("concesionario").like("%andino%"), "andino")
    .otherwise(col("concesionario"))
)

# convertir precios negativos a positivos
df2 = df2.withColumn("precio", abs(col("precio")))

print("Datos limpios")
df2.show(50, False)

# ===============================
# TRANSFORMACIONES
# ===============================

# Precio promedio por marca
precio_promedio_marca = df2.groupBy("marca") \
    .agg(round(avg("precio"), 2).alias("precio_promedio"))

# Marca con precio promedio más bajo
marca_mas_barata = precio_promedio_marca \
    .orderBy(col("precio_promedio").asc()) \
    .limit(1)

# Marca más vendida
ventas_marca = df2.groupBy("marca") \
    .agg(count("*").alias("numero_ventas"))

marca_mas_vendida = ventas_marca \
    .orderBy(col("numero_ventas").desc()) \
    .limit(1)

# Gasto total por cliente
gasto_cliente = df2.groupBy("cliente") \
    .agg(round(_sum("precio"), 2).alias("gasto_total"))

# Cliente con mayor gasto
cliente_mayor = gasto_cliente \
    .orderBy(col("gasto_total").desc()) \
    .limit(1)

# Cliente con menor gasto
cliente_menor = gasto_cliente \
    .orderBy(col("gasto_total").asc()) \
    .limit(1)

# Ventas por concesionario
ventas_concesionario = df2.groupBy("concesionario") \
    .agg(count("*").alias("numero_ventas")) \
    .orderBy(col("numero_ventas").desc())

# Concesionario con mayor número de ventas
concesionario_top = ventas_concesionario.limit(1)

# ===============================
# RESULTADOS
# ===============================

print("Precio promedio por marca")
precio_promedio_marca.show()

print("Marca con precio promedio más bajo")
marca_mas_barata.show()

print("Marca más vendida")
marca_mas_vendida.show()

print("Cliente con mayor gasto")
cliente_mayor.show()

print("Cliente con menor gasto")
cliente_menor.show()

print("Ventas por concesionario")
ventas_concesionario.show()

print("Concesionario con más ventas")
concesionario_top.show()

# ===============================
# LOAD
# ===============================

precio_promedio_marca.coalesce(1) \
    .write.mode("overwrite") \
    .option("header", True) \
    .csv("out/precio_promedio_marca")

marca_mas_barata.coalesce(1) \
    .write.mode("overwrite") \
    .option("header", True) \
    .csv("out/marca_mas_barata")

marca_mas_vendida.coalesce(1) \
    .write.mode("overwrite") \
    .option("header", True) \
    .csv("out/marca_mas_vendida")

cliente_mayor.coalesce(1) \
    .write.mode("overwrite") \
    .option("header", True) \
    .csv("out/cliente_mayor_gasto")

cliente_menor.coalesce(1) \
    .write.mode("overwrite") \
    .option("header", True) \
    .csv("out/cliente_menor_gasto")

ventas_concesionario.coalesce(1) \
    .write.mode("overwrite") \
    .option("header", True) \
    .csv("out/ventas_por_concesionario")

concesionario_top.coalesce(1) \
    .write.mode("overwrite") \
    .option("header", True) \
    .csv("out/concesionario_top")

spark.stop()