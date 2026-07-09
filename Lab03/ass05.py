# Bài 5: Phân Tích Đánh Giá Theo Occupation (Nghề nghiệp) Của Người Dùng
# * Mục tiêu:
#   * Tính trung bình rating và tổng số lượt đánh giá cho từng Occupation.
# * Giải pháp:
#   * Tạo dictionary từ users.txt với mapping UserID → Occupation.
#   * Với mỗi rating, gán thông tin Occupation theo UserID.
#   * Phát hành cặp key-value với key là Occupation và value là (rating, 1).
#   * Reduce để tính tổng điểm và số lượt cho mỗi Occupation, sau đó tính trung bình rating.

from pyspark import SparkConf, SparkContext

conf = SparkConf().setAppName("OccupationRatingAnalysis").setMaster("local[*]")
sc = SparkContext(conf=conf)

users = sc.textFile("users.txt")
users_rdd = users.map(lambda line: line.split(",")).map(lambda x: (x[3], x[0]))
# (occupation_id, user_id)

occu = sc.textFile("occupation.txt")
occu_rdd = occu.map(lambda line: line.split(",")).map(lambda x: (x[0], x[1]))
# (occupation_id, occupation_name)
occu_dict = occu_rdd.collectAsMap()

user_occu_joined = users_rdd.join(occu_rdd)
# (occupation_id, (user_id, occupation_name))
user_occu_joined = user_occu_joined.map(lambda x: (x[1][0], (x[0], x[1][1])))
# (user_id, (occupation_id, occupation_name))
ratings_rdd = sc.textFile("ratings_1.txt,ratings_2.txt")
ratings_mapped = ratings_rdd.map(lambda line: line.split(",")).map(lambda x: (x[0], (float(x[2]), 1)))
# (user_id, (rating, 1)))

joined_rdd = user_occu_joined.join(ratings_mapped)
# (user_id, ((occupation_id, occupation_name), (rating, 1)))

occu_ratings_kv = joined_rdd.map(lambda x: (x[1][0][1], x[1][1]))
# key-value với key là Occupation id và value là (rating, 1)
total_rdd = occu_ratings_kv.reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
#  (occupation, (sum_rating, total_rating))
occu_ratings = total_rdd.mapValues(lambda x: (round(x[0] / x[1], 2), x[1]))
# (occupation, (avg_rating, total_rating))

print("Ass 05 Results: ")
for occu, (avg_rating, total_rating) in occu_ratings.collect():
    print(f"Occupation: {occu} | Avg ratiing: {avg_rating} | Total rating: {total_rating}")


