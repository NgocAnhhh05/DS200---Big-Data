# Bài 3: Phân tích đánh giá theo giới tính
# * Mục tiêu:
#   * Tính điểm trung bình của mỗi phim theo giới tính.
# * Giải pháp
#   * Bước 1: Tạo map (UserID → Gender).
#   * Bước 2: Join với ratings để thêm thông tin giới tính.
#   * Bước 3: Tính trung bình rating cho mỗi phim theo từng giới tính.

from pyspark import SparkConf, SparkContext

conf = SparkConf().setAppName("GenderRatingAnalysis").setMaster("local[*]")
sc = SparkContext(conf=conf)

users_rdd = sc.textFile("users.txt")
#  1,M,28,3,12345

users_gender_rdd = users_rdd.map(lambda line: line.split(",")).map(lambda x: (x[0], x[1]))
# (7,M)

ratings_rdd = sc.textFile("ratings_1.txt,ratings_2.txt")
# 7,1020,4.5,1577836800

user_ratings_rdd = ratings_rdd.map(lambda line: line.split(",")).map(lambda x: (x[0], (x[1], float(x[2]))))
# ('7', ('1020', 4.5))

joined_rdd = users_gender_rdd.join(user_ratings_rdd)
# (7, (M, (4.5, 1020)))
# x = (UserID, (Gender, (MovieID, Rating)))
# x[1][1][0] là MovieID, x[1][0] là Gender, x[1][1][1] là Rating
#  change key into (movieId, gender)
movie_gender_kv = joined_rdd.map(lambda x: ((x[1][1][0], x[1][0]), (x[1][1][1], 1)))
# Kết quả: ((MovieID, Gender), (Rating, 1)) -> ví dụ: (('1020', 'M'), (4.5, 1))

totals_rdd = movie_gender_kv.reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))


avg_by_gender = totals_rdd.mapValues(lambda x:  round(x[0]/ x[1], 2))

print("Ass 03 Result: ")
for (movie_id, gender), avg_rating in avg_by_gender.collect():
    print(f"Movie: {movie_id} | Gender: {gender} | Avg_rating: {avg_rating}")
sc.stop()