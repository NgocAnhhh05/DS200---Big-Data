from pyspark import SparkConf, SparkContext


conf = SparkConf(). setAppName("MovieRatingAnalysis").setMaster("local[*]")
sc = SparkContext(conf=conf)

movies_rdd = sc.textFile("movies.txt")
movie_title_dict =  movies_rdd.map(lambda line: line.split(",")).map(lambda x: (x[0], x[1])).collectAsMap()

ratings_rdd = sc.textFile("ratings_1.txt,ratings_2.txt")
ratings_mapped = ratings_rdd.map(lambda line: line.split(",")).map(lambda x: (x[1], (float(x[2]), 1)))

ratings_totals = ratings_mapped.reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))

ratings_avg = ratings_totals.mapValues(lambda x: (round(x[0]/ x[1], 2), x[1]))

filtered_ratings = ratings_avg.filter(lambda x: x[1][1] >= 5)

highest_rated_movies = filtered_ratings.max(key=lambda x: x[1][0])

movie_id = highest_rated_movies[0]
avg_score = highest_rated_movies[1][0]
total_reviews = highest_rated_movies[1][1]
movie_name = movie_title_dict.get(movie_id, 'unknown')

print("-" *50 + "\n")
print(f"Movie with the highest avg score is: {movie_name} - movie id: {movie_id}")
print(f"Avg score: {avg_score}")
print(f"Total reviews: {total_reviews}")

sc.stop()