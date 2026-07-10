# 1.	Hãy đọc dữ liệu từ các file csv, sử dụng tự suy ra kiểu dữ liệu cho mỗi cột.
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("Lab04_Ass01")
    .master("local[*]")
    .getOrCreate()
)

data_dir = "../data"
output_file = "../output/ass01.txt"

customer_df = spark.read.csv(f"{data_dir}/Customer_List.csv", sep=";", header=True, inferSchema=True)

order_items_df = spark.read.csv(f"{data_dir}/Order_Items.csv", sep=";", header=True, inferSchema=True)
order_reviews_df = spark.read.csv(
    f"{data_dir}/Order_Reviews.csv", sep=";", header=True, inferSchema=True
)
orders_df = spark.read.csv(
    f"{data_dir}/Orders.csv", sep=";", header=True, inferSchema=True
)
products_df = spark.read.csv(
    f"{data_dir}/Products.csv", sep=";", header=True, inferSchema=True
)

with open(output_file, "w", encoding="utf-8") as f:
    f.write("Table schemas: \n")
    f.write("1. Customer list schema: \n")
    customer = customer_df._jdf.schema().treeString()
    f.write( customer + "\n")
    print("Table schemas: \n")
    print("1. Customer list schema: \n")
    print(customer)

    f.write("2. Order list schema: \n")
    order = orders_df._jdf.schema().treeString()
    f.write(order + "\n")
    print("2. Order list schema: \n")
    print(order)

    f.write("3. ORDER ITEMS SCHEMA:\n")
    order_item = order_items_df._jdf.schema().treeString()
    f.write(order_item + "\n")
    print("3. ORDER ITEMS SCHEMA:\n")
    print(order_item)

    f.write("4. PRODUCTS SCHEMA:\n")
    product = products_df._jdf.schema().treeString()
    f.write(product+ "\n")
    print("4. PRODUCTS SCHEMA:\n")
    print(product)

    f.write("5. ORDER REVIEWS SCHEMA:\n")
    order_review = order_reviews_df._jdf.schema().treeString()
    f.write(order_review+ "\n")
    print("5. ORDER REVIEWS SCHEMA:\n")
    print(order_review)

spark.stop()