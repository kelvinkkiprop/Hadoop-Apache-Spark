from pyspark.sql import SparkSession
from pyspark.sql.functions import col, regexp_replace, sum as _sum, avg

#========================================================
# Create_spark_session_and_load_dataset
#========================================================
spark = SparkSession.builder.appName("Kenya 2019 Celsus Population Analysis") \
    .master("local[*]").getOrCreate()
df = spark.read.csv("data/2019-population_census-report-per-county.csv", header=True, inferSchema=True)

print("RAW DATA")
df.show(5)
# print("COLUMNS")
# print(df.columns)
# Rename_long_column_names
df = df.withColumnRenamed("Male population 2019", "Male") \
.withColumnRenamed("Female population 2019", "Female") \
.withColumnRenamed("Intersex population 2019", "Intersex") \
.withColumnRenamed("Total_Population19", "Total")

#========================================================
# Clean_numeric_columns
#========================================================
clean_df = df.withColumn("Male", regexp_replace(col("Male"), ",", "").cast("int")) \
             .withColumn("Female", regexp_replace(col("Female"), ",", "").cast("int")) \
             .withColumn("Intersex", regexp_replace(col("Intersex"), ",", "").cast("int")) \
             .withColumn("Total", regexp_replace(col("Total"), ",", "").cast("int"))
print("CLEANED DATA")
clean_df.show(5)

#========================================================
# Total population per county
#========================================================
county_pop = clean_df.groupBy("County").agg(_sum("Total").alias("Total_Population"))
print("COUNTY POPULATION")
county_pop.show

#========================================================
# Outliers_ie_highest_and_lowest_counties
#========================================================
print("MOST POPULATED COUNTY")
county_pop.orderBy(col("Total_Population").desc()).show(1)

print("LEAST POPULATED COUNTY")
county_pop.orderBy(col("Total_Population").asc()).show(1)

#========================================================
# Spark_SQL
#========================================================
clean_df.createOrReplaceTempView("population")
print("SQL - Counties above 500k population")
spark.sql("""
    SELECT County, SUM(Male + Female + Intersex) AS Total
    FROM population
    GROUP BY County
    HAVING Total > 500000
    ORDER BY Total DESC
""").show()
spark.stop()