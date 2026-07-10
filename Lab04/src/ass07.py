# 7.  Xác định sản phẩm có số lượng bán ra cao nhất và tính điểm đánh giá trung bình cho từng sản phẩm
import pyspark.sql.functions as F
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("Lab04_Ass07")
    .master("local[*]")
    .getOrCreate()
)

data_dir = "../data"
output_file = "../output/ass07.txt"

order_items_df = spark.read.csv(
    f"{data_dir}/Order_Items.csv", sep=";", header=True, inferSchema=True
)
reviews_df = spark.read.csv(
    f"{data_dir}/Order_Reviews.csv", sep=";", header=True, inferSchema=True
)

product_sales_df = order_items_df.groupBy("Product_ID").agg(F.count("Order_ID").alias("Total_product_sales"))

cleaned_review_df = reviews_df.withColumn("Review_Score", F.expr("try_cast(Review_Score as int)"))\
.filter(F.col("Review_Score").isNotNull())\
.filter((F.col("Review_Score") >= 1) & (F.col("Review_Score") <= 5))

rating_product_df = cleaned_review_df.join(order_items_df, on="Order_ID", how="inner")

avg_rating_score_df = rating_product_df.groupBy("Product_ID").agg(F.round(F.avg("Review_Score"),2).alias("Avg_score"))

final = product_sales_df.join(avg_rating_score_df, on="Product_ID", how='inner')
max_sales = final.orderBy(F.desc("Total_product_sales")).first()

with open(output_file, "w", encoding="utf-8") as f:
    f.write("SẢN PHẨM CÓ SỐ LƯỢNG BÁN RA CAO NHẤT:\n")
    f.write(f"- Product ID: {max_sales['Product_ID']}\n")
    f.write(f"- Tổng số lượng bán ra: {max_sales['Total_product_sales']:,} sản phẩm\n")
    f.write(f"- Điểm đánh giá trung bình: {max_sales['Avg_score']}\n\n")

    f.write("-" * 50)
    f.write(f"{'Product ID':<35}| {'Total sales':<15}     | {'Avg score':<15}")
    for row in final.orderBy(F.col("Total_product_sales").desc()).collect():
        r_rating = row["Avg_score"] if row["Avg_score"] is not None else "N/A"
        f.write(f"{row['Product_ID']:<35} | {row['Total_product_sales']:<15,} | {r_rating:<15}\n")

spark.stop()


