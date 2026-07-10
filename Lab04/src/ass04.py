# 4.	Phân tích số lượng đơn hàng nhóm theo năm, tháng đặt hàng (Hiển thị theo năm tăng dần, tháng giảm dần)

# 2. Order list schema:
# root
#  |-- Order_ID: string (nullable = true)
#  |-- Customer_Trx_ID: string (nullable = true)
#  |-- Order_Status: string (nullable = true)
#  |-- Order_Purchase_Timestamp: timestamp (nullable = true)
#  |-- Order_Approved_At: timestamp (nullable = true)
#  |-- Order_Delivered_Carrier_Date: timestamp (nullable = true)
#  |-- Order_Delivered_Customer_Date: timestamp (nullable = true)
#  |-- Order_Estimated_Delivery_Date: timestamp (nullable = true)
from pyspark.sql import SparkSession
from pyspark.sql.functions import asc, desc, month, year

spark = (
    SparkSession.builder.appName("Lab04_Ass04")
    .master("local[*]")
    .getOrCreate()
)

data_dir = "../data"
output_file = "../output/ass04.txt"

orders_df = spark.read.csv(f"{data_dir}/Orders.csv", sep=";", header=True, inferSchema=True)

# Trích xuất Năm và Tháng từ cột Order_Purchase_Timestamp bằng hàm .withColumn()
# .withColumn("tên_cột_mới", công_thức_tính)
orders_with_time = orders_df.withColumn("Year", year("Order_Purchase_Timestamp")).withColumn("Month", month("Order_Purchase_Timestamp"))

time_analysis = (orders_with_time.groupBy("Year", "Month")
                                .count()
                                .orderBy(asc("Year"),desc("Month")))
result_data = time_analysis.collect()

with open(output_file, "w", encoding="utf-8") as f:
    f.write(f"{'Year '} | {'Month '} | {"Number of order "} \n")
    for row in result_data:
        f.write(f"{row['Year']} | {row['Month']} | {row['count']} \n")

spark.stop()
