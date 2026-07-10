# 2.	Thống kê tổng số đơn hàng, số lượng khách hàng và người bán.
from pyspark.sql import SparkSession
from pyspark.sql.functions import count_distinct

spark = (
    SparkSession.builder.appName("Lab04_Ass02")
    .master("local[*]")
    .getOrCreate()
)

data_dir = "../data"
output_file = "../output/ass02.txt"

orders_df = spark.read.csv(f"{data_dir}/Orders.csv", sep=";", header=True, inferSchema=True)

customers_df = spark.read.csv(f"{data_dir}/Customer_List.csv", sep=";", header=True, inferSchema=True)

order_item_df = spark.read.csv(f"{data_dir}/Order_Items.csv", sep=";", header=True, inferSchema=True)

total_orders = orders_df.count()

total_customers = customers_df.select(count_distinct("Customer_Trx_ID")).collect()[0][0]

total_sellers = order_item_df.select(count_distinct("Seller_ID")).collect()[0][0]

print(f"Tổng số lượng đơn hàng ghi nhận: {total_orders:,} đơn hàng\n")
print(f"Tổng số lượng khách hàng duy nhất: {total_customers:,} khách hàng\n")
print(f"Tổng số lượng người bán duy nhất: {total_sellers:,} người bán\n")

with open(output_file, "w", encoding="utf-8") as f:
    f.write(f"Tổng số lượng đơn hàng ghi nhận: {total_orders:,} đơn hàng\n")
    f.write(f"Tổng số lượng khách hàng duy nhất: {total_customers:,} khách hàng\n")
    f.write(f"Tổng số lượng người bán duy nhất: {total_sellers:,} người bán\n")
spark.stop()

