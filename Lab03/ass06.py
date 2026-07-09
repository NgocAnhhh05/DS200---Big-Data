# Bài 6: Phân Tích Đánh Giá Theo Thời Gian
# * Mục tiêu:
#   * Tính tổng số lượt đánh giá và điểm trung bình cho mỗi năm.
# * Giải pháp:
#   * Đọc dữ liệu ratings (từ cả ratings_1.txt và ratings_2.txt).
#   * Sử dụng hàm trợ giúp để chuyển đổi Timestamp (dạng Unix) thành năm (Year).
#   * Với mỗi dòng ratings, phát hành cặp key-value với key là năm và value là (rating, 1).
#   * Reduce để tính tổng điểm và số lượt cho mỗi năm, sau đó tính trung bình.

import os
from datetime import datetime
from pyspark import SparkConf, SparkContext


conf = SparkConf().setAppName("TemporalRatingAnalysis").setMaster("local[*]")
sc = SparkContext(conf=conf)


def get_year_from_timestamp(timestamp_str):
    try:
        ts = int(timestamp_str)
        return str(datetime.fromtimestamp(ts).year)
    except (ValueError, TypeError):
        return "Unknown"


ratings_rdd = sc.textFile("ratings_1.txt,ratings_2.txt")


year_ratings_kv = ratings_rdd.map(lambda line: line.split(",")).map(
    lambda x: (get_year_from_timestamp(x[3]), (float(x[2]), 1))
)

filtered_kv = year_ratings_kv.filter(lambda x: x[0] != "Unknown")

totals_by_year = filtered_kv.reduceByKey(
    lambda a, b: (a[0] + b[0], a[1] + b[1])
)

avg_by_year = totals_by_year.mapValues(
    lambda x: (round(x[0] / x[1], 2), x[1])
)

sorted_results = avg_by_year.sortByKey()


for year, (avg_rating, total_ratings) in sorted_results.collect():
    print(
        f"Năm: {year} | Điểm trung bình: {avg_rating:5} | Tổng số lượt đánh giá: {total_ratings}"
    )

sc.stop()