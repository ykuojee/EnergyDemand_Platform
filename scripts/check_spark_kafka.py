"""Check that the pinned Spark Kafka source is loadable."""
from pyspark.sql import SparkSession

spark = SparkSession.builder.master("local[1]").appName("check-kafka-connector").getOrCreate()
try:
    cls = spark._jvm.Thread.currentThread().getContextClassLoader().loadClass("org.apache.spark.sql.kafka010.KafkaSourceProvider")
    print("Kafka source:", cls.getName())
finally:
    spark.stop()
