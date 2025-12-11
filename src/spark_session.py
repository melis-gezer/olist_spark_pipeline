import os
from pyspark.sql import SparkSession

JAVA_HOME = r"C:\Program Files\Eclipse Adoptium\jdk-17.0.17.10-hotspot"
HADOOP_HOME = r"C:\hadoop"

os.environ["JAVA_HOME"] = JAVA_HOME
os.environ["HADOOP_HOME"] = HADOOP_HOME
os.environ["hadoop.home.dir"] = HADOOP_HOME
os.environ["PATH"] = rf"{JAVA_HOME}\bin;{HADOOP_HOME}\bin;" + os.environ.get("PATH", "")

print("DEBUG JAVA_HOME:", os.environ.get("JAVA_HOME"))
print("DEBUG HADOOP_HOME:", os.environ.get("HADOOP_HOME"))
# ----------------------------------------------------


def get_spark(app_name: str = "olist_spark"):

    warehouse_location = os.path.abspath("spark-warehouse")

    spark = (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.warehouse.dir", warehouse_location)
        .getOrCreate()
    )
    return spark
