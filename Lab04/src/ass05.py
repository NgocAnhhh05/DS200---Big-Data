# 5.	Thống kê điểm đánh giá trung bình, số lượng đánh giá theo từng mức (ví dụ: 1 đến 5).
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, asc, expr, max

spark = (
    SparkSession.builder.appName("Lab04_Ass05")
    .master("local[*]")
    .getOrCreate()
)

data_dir = "../data"
output_file = "../output/ass05.txt"

reviews_df = spark.read.csv(f"{data_dir}/Order_Reviews.csv", sep=";", header=True, inferSchema=True)

clean_review_df = reviews_df.withColumn("Review_Score", expr("try_cast(Review_Score as int)"))\
.filter(col("Review_Score").isNotNull())\
.filter((col("Review_Score")>=1) & (col("Review_Score") <= 5))

max_rating = clean_review_df.agg(max(col("Review_Score"))).collect()[0][0]
avg_rating = clean_review_df.agg(avg("Review_Score")).collect()[0][0]
rating = reviews_df.groupBy("Review_Score").count().orderBy(asc("Review_Score"))
results = rating.collect()

with open(output_file, "w", encoding="utf-8") as f:
    f.write(f"Average rating: {round(avg_rating, 2)}/{max_rating}\n")
    f.write("Rating Score | Number of review \n" )
    for row in results:
        f.write(f"{row['Review_Score']} | {row['count']}\n")

spark.stop()



