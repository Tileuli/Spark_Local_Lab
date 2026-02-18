from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, desc, avg

spark = SparkSession.builder \
    .appName("ApacheSparkLocalLab") \
    .master("local[*]") \
    .getOrCreate()

# Task 1
data = [10, 20, 30, 40, 50]
df_numbers = spark.createDataFrame([(x,) for x in data], ["numbers"])
df_numbers.show()

# Task 2
df_numbers = df_numbers.withColumn("double_value", col("numbers") * 2)
df_numbers.show()

# Task 3
df_numbers.filter(col("numbers") > 25).show()

# Task 4
df_json = spark.read.option("multiline", "true").json("data.json")
df_json.printSchema()
df_json.show()

# Task 5
df_json.filter(col("age") >= 21).show()

# Task 6
df_json = df_json.withColumn(
    "is_adult",
    when(col("age") >= 18, "Yes").otherwise("No")
)
df_json.show()

# Task 7
city_group = df_json.groupBy("city").count()
city_group.show()

# Task 8
df_json.orderBy(desc("age")).show()

# Task 9
df_scores = df_json \
    .withColumn("math_score", col("scores.math")) \
    .withColumn("english_score", col("scores.english"))
df_scores.select("name", "math_score", "english_score").show()

# Task 10
rdd = spark.sparkContext.parallelize(
    ['spark','hadoop','spark','python','spark']
)
word_count_rdd = rdd.map(lambda x: (x, 1)) \
                    .reduceByKey(lambda a, b: a + b)
print(word_count_rdd.collect())

# Task 11
df_word_count = word_count_rdd.toDF(["word", "count"])
df_word_count.show()

# Task 12
city_group.write.mode("overwrite").csv("city_count_output", header=True)

# Task 13
df_json.select(avg("age")).show()

# Task 14
df_json.orderBy(desc("age")).limit(1).show()

spark.stop()
