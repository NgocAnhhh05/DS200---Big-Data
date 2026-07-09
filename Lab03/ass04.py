# Bài 4: Phân tích đánh giá theo nhóm tuổi
# * Mục tiêu:
#   * Phân loại người dùng theo nhóm tuổi và tính điểm trung bình của mỗi phim theo từng nhóm.
# * Giải pháp
#   * Bước 1: Tạo map (UserID → Age Group).
#   * Bước 2: Join với ratings để thêm nhóm tuổi.
#   * Bước 3: Tính trung bình điểm đánh giá theo nhóm tuổi.


from pyspark import SparkConf, SparkContext

conf = SparkConf().setAppName("MovieAgeAnalysis").setMaster("local[*]")
sc = SparkContext(conf=conf)

def get_age_group(age_str):
    try:
        age = int(age_str)
        if age < 18:
            return "under 18"
        elif 18 <=age <= 24:
            return "18-24"
        elif 25 <= age <= 34:
            return "25-34"
        elif 35 <= age <= 44:
            return "35-44"
        elif 45 <= age <= 54:
            return "45-54"
        elif 55 <= age <= 64:
            return "55-64"
        else:
            return "65+"
    except ValueError:
        return "unknown"


users_rdd = sc.textFile("users.txt")
# 2,F,35,7,23456
users_age_rdd = users_rdd.map(lambda line: line.split(",")).map(lambda x: (x[0], get_age_group(x[2])))
# (26, 35)

ratings_rdd = sc.textFile("ratings_1.txt,ratings_2.txt")
# 26,1050,3.0,1580342400
ratings_users_rdd = ratings_rdd.map(lambda line: line.split(",")).map(lambda x: (x[0], (x[1], x[2])))
# (26, (1050, 3.0))

joined_rdd = users_age_rdd.join(ratings_users_rdd)
# (26,(35, (1050, 3.0)))
#  change key into movie id + age

age_ratings_rdd = joined_rdd.map(lambda x: ((x[1][1][0], x[1][0]), (float(x[1][1][1]), 1)))
# ((1050, 35), (3.0, 1))
ratings_total = age_ratings_rdd.reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))

avg_ratings = ratings_total.mapValues(lambda x: round(x[0] / x[1], 2))

print("Ass 04 Results")
for (movieId, age), avg_rating in avg_ratings.collect():
    print(f"Movie: {movieId} | Age: {age} | Avg rating: {avg_rating}")

sc.stop()


