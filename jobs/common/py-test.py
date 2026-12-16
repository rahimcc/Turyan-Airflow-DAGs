from pyspark.sql import SparkSession
spark = SparkSession.builder.appName("pi_test").getOrCreate()
print(spark.range(1000000).count())
spark.stop()