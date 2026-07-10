# 9.  Nhóm khách hàng dựa trên số lượng đơn hàng, giá trị trung bình của đơn hàng và tần suất mua sắm.

import os
from pyspark.sql import SparkSession
import pyspark.sql.functions as F

spark = (
    SparkSession.builder.appName("Lab04_Ass09")
    .master("local[*]")
    .getOrCreate()
)

data_dir = "../data"
output_file = "../output/ass09.txt"

orders_df = spark.read.csv(f"{data_dir}/Orders.csv", sep=";", header=True, inferSchema=True)
order_items_df = spark.read.csv(f"{data_dir}/Order_Items.csv", sep=";", header=True, inferSchema=True)


order_value_df = order_items_df.groupBy("Order_ID").agg(
    F.sum(F.col("Price") + F.col("Freight_Value")).alias("Total_Order_Value")
)

customer_orders = orders_df.join(order_value_df, on="Order_ID", how="inner")

customer_stats = customer_orders.groupBy("Customer_Trx_ID").agg(
    F.count("Order_ID").alias("Order_Count"),
    F.round(F.avg("Total_Order_Value"), 2).alias("Avg_Order_Value")
)


segmented_customers = customer_stats.withColumn(
    "Customer_Segment",
    F.when(F.col("Order_Count") > 3, "Loyal")
     .when((F.col("Order_Count") >= 2) & (F.col("Order_Count") <= 3), "Regular")
     .otherwise("New")
)


segment_analysis = segmented_customers.groupBy("Customer_Segment").agg(
    F.count("Customer_Trx_ID").alias("Total_Customers"),
    F.round(F.avg("Avg_Order_Value"), 2).alias("Segment_Avg_Spend")
).orderBy(F.col("Total_Customers").desc())


summary_results = segment_analysis.collect()
sample_customers = segmented_customers.orderBy(F.col("Avg_Order_Value").desc()).collect()

with open(output_file, "w", encoding="utf-8") as f:

    f.write("1. BÁO CÁO TỔNG QUAN CÁC NHÓM KHÁCH HÀNG:\n")
    f.write(f"{'Nhóm khách hàng':<20} | {'Số lượng khách':<18} | {'Chi tiêu TB mỗi đơn':<20}\n")
    f.write("-" * 65 + "\n")
    for row in summary_results:
        f.write(f"{row['Customer_Segment']:<20} | {row['Total_Customers']:<18,} | {row['Segment_Avg_Spend']:<20,}\n")

    f.write("\n" + "="*65 + "\n\n")

    f.write("2. DANH SÁCH MẪU KHÁCH HÀNG TIÊU BIỂU (TOP CHI TIÊU):\n")
    f.write(f"{'Mã Khách Hàng (ID)':<35} | {'Số đơn':<8} | {'Chi tiêu TB':<15} | {'Phân hạng':<15}\n")
    f.write("-" * 80 + "\n")
    for row in sample_customers:
        f.write(f"{row['Customer_Trx_ID']:<35} | {row['Order_Count']:<8} | {row['Avg_Order_Value']:<15,} | {row['Customer_Segment']:<15}\n")

spark.stop()