# 6.  Tính doanh thu (giá sản phẩm + phí vận chuyển) trong năm 2024 và nhóm theo danh mục sản phẩm

# 3. ORDER ITEMS SCHEMA:
# root
#  |-- Order_ID: string (nullable = true)
#  |-- Order_Item_ID: integer (nullable = true)
#  |-- Product_ID: string (nullable = true)
#  |-- Seller_ID: string (nullable = true)
#  |-- Shipping_Limit_Date: timestamp (nullable = true)
#  |-- Price: double (nullable = true)
#  |-- Freight_Value: double (nullable = true)

from pyspark.sql import SparkSession
from pyspark.sql.functions import year, col, sum

spark = (
    SparkSession.builder.appName("Lab04_Ass06")
    .master("local[*]")
    .getOrCreate()
)

data_dir = "../data"
output_file = "../output/ass06.txt"

orders_df = spark.read.csv(f"{data_dir}/Orders.csv", sep=";", header=True, inferSchema=True)

products_df = spark.read.csv(f"{data_dir}/Products.csv", sep=";", header=True, inferSchema=True)

order_item_df = spark.read.csv(f"{data_dir}/Order_Items.csv", sep=";", header=True, inferSchema=True)

joined_df = order_item_df.join(orders_df, on="Order_ID", how="inner").join(products_df, on="Product_ID", how="inner")

joined_2024_df = joined_df.withColumn("Year", year("Order_Purchase_Timestamp")).filter(col("Year") == "2024")

item_analysis = (
    joined_2024_df.groupBy("Product_Category_Name")
    .agg(sum(col("Price") + col("Freight_Value")).alias("Revenue"))
    .orderBy(col("Revenue").desc())
)
result = item_analysis.collect()

with open(output_file, "w", encoding="utf-8") as f:
    f.write("Revenue in 2024: \n")
    f.write(f"{'Product Categories':<18} | {'Revenue':<18} \n")
    for row in result:
        f.write(f"{row['Product_Category_Name']:<18} | {round(row['Revenue'],2):,}\n")

spark.stop()