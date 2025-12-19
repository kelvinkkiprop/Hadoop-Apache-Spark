# import 
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, regexp_replace, when
# Create_Spark_Session
spark = SparkSession.builder \
    .appName("Kenya Agricultural Production 2017-2022") \
    .master("local[*]").getOrCreate()
# Load_CSV_without_header
df = spark.read.csv("data/recorded-marketed-agricultural-production-at-current-prices.csv", header=True, inferSchema=True)
df.show(5)
# Rename_columns
columns = ["Item","2017","2018","2019","2020","2021","2022"]
df = df.toDF(*columns)

# Assign_category_based_on_item
df = df.withColumn(
    "Category",
    when(col("Item").rlike("Maize|Wheat|Others"), "Crops")
    .when(col("Item").rlike("Cut flowers|Vegetables|Fruits"), "Horticulture")
    .when(col("Item").rlike("Sugarcane|Pyrethrum"), "Cash Crops")
    .when(col("Item").rlike("Coffee|Tea|Sisal"), "Plantation Crops")
    .when(col("Item").rlike("Cattle|Goats|Milk|Chicken"), "Livestock")
    .otherwise("Unknown")
)
# Clean_numeric_columns_i.e.,_remove_commas_strange
years = ["2017","2018","2019","2020","2021","2022"]
for y in years:
    df = df.withColumn(y, regexp_replace(col(y), "[^0-9.]", "").cast("float"))
df.show(10, truncate=False)
# Convert_wide_to_long_format
expr_str = ",".join([f"'{y}', `{y}`" for y in years])
df_long = df.selectExpr("Category", "Item", f"stack({len(years)}, {expr_str}) as (Year, Production_Tons)")
df_long.show(10)
# Create_temp_view_for_Spark_SQL
df_long.createOrReplaceTempView("agri_data")

# Example_Spark_SQL_queries
total_per_year = spark.sql("""
    SELECT Year, SUM(Production_Tons) as Total_Production
    FROM agri_data
    GROUP BY Year
    ORDER BY Year
""")
total_per_year.show()
top_crops_2022 = spark.sql("""
    SELECT Item, Production_Tons
    FROM agri_data
    WHERE Category = 'Crops' AND Year = '2022'
    ORDER BY Production_Tons DESC
    LIMIT 5
""")
top_crops_2022.show()
livestock_trends = spark.sql("""
    SELECT Year, SUM(Production_Tons) as Livestock_Production
    FROM agri_data
    WHERE Category = 'Livestock'
    GROUP BY Year
    ORDER BY Year
""")
livestock_trends.show()
spark.stop() # Stop_spark