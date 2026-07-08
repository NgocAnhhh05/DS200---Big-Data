# Bài 2: Phân tích đánh giá theo thể loại
# * Mục tiêu:
#   * Tính điểm trung bình của từng thể loại phim.
# * Giải pháp
#   * Bước 1: Tạo map (MovieID → List of Genres).
#   * Bước 2: Map từ MovieID → Rating → (Genre, Rating).
#   * Bước 3: Tính trung bình điểm đánh giá cho từng thể loại.

# 1003,Schindler's List (1993),Biography|Drama|History

from pyspark import SparkConf, SparkContext

conf = SparkConf().setAppName("MovieGenreAnalysis").setMaster("local[*]")
sc = SparkContext(conf=conf)

movies_rdd = sc.textFile("movies.txt")

movies_genre_rdd = movies_rdd.map(lambda line: line.split(",")).map(lambda x: (x[0], x[2].split("|")))
# ('1003', ['Biography', 'Drama', 'History'])

ratings_rdd = sc.textFile("ratings_1.txt,ratings_2.txt")
ratings_mapped = ratings_rdd.map(lambda line: line.split(",")).map(lambda x: (x[1], float(x[2])))

joined_rdd = ratings_mapped.join(movies_genre_rdd)
# ('1003', (5.0, ['Biography', 'Drama', 'History']))

genre_ratings = joined_rdd.flatMapValues(
    lambda x: [(genre, (x[0], 1)) for genre in x[1]]
).map(lambda x: x[1])
# ('Biography', (5.0, 1))
# ('Drama', (5.0, 1))
# ('History', (5.0, 1))

genre_total = genre_ratings.reduceByKey(
    lambda a, b: (a[0] + b[0], a[1] + b[1])
)
genre_avg = genre_total.mapValues(lambda x: round(x[0] / x[1], 2))

print("Ass02 results: \n")
print("-" * 50)
for genre, avg_rating in genre_avg.collect():
    print(f"Genre: {genre} - Avg rating: {avg_rating}")

sc.stop()