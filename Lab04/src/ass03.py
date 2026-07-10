# 3.	Phân tích số lượng đơn hàng theo quốc gia, sắp xếp theo thứ tự giảm dần.
from pyspark.sql import SparkSession
from pyspark.sql.functions import desc

spark = (
    SparkSession.builder.appName("Lab04_Ass03")
    .master("local[*]")
    .getOrCreate()
)

data_dir = "../data"
output_file = "../output/ass03.txt"

orders_df = spark.read.csv(f"{data_dir}/Orders.csv", sep=";", header=True, inferSchema=True)

customers_df = spark.read.csv(f"{data_dir}/Customer_List.csv", sep=";", header=True, inferSchema=True)

joined_df = orders_df.join(customers_df, on = "Customer_Trx_ID", how="inner")

country_analysis = (
    joined_df.groupBy("Customer_Country").count().orderBy(desc("count"))
)

result = country_analysis.collect()

with open(output_file, "w", encoding="utf-8") as f:
    f.write(f"{'Country':<30} | {'Number of order':<20}")
    for row in result:
        country = row['Customer_Country'] if row['Customer_Country'] else 'unknown'
        order_count = row['count']
        f.write(f"{country:<30} | {order_count:<20}")

spark.stop()