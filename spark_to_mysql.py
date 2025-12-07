import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, when, sum, avg, window, to_timestamp, hour, round, lit, coalesce, \
    regexp_replace, dayofweek, concat
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

# --- DATABASE CONFIGURATION ---
MYSQL_HOST = "localhost"
MYSQL_PORT = "3306"
MYSQL_DATABASE = "hospital_db"
MYSQL_USER = "root"
MYSQL_PASSWORD = "yara123"  # Ensure this matches your local setup

MYSQL_URL = f"jdbc:mysql://{MYSQL_HOST}:{MYSQL_PORT}/{MYSQL_DATABASE}"
MYSQL_PROPERTIES = {
    "user": MYSQL_USER,
    "password": MYSQL_PASSWORD,
    "driver": "com.mysql.cj.jdbc.Driver"
}


# --- Batch Writing Functions ---

def write_occupancy_to_mysql(df, epoch_id):
    print(f"--- Writing Occupancy Batch {epoch_id} ---")
    if not df.isEmpty():
        df.write \
            .jdbc(url=MYSQL_URL, table="bed_occupancy", mode="overwrite", properties=MYSQL_PROPERTIES)
        print("--- Occupancy Success ---")


def write_wait_times_to_mysql(df, epoch_id):
    print(f"--- Writing ER Wait Time Batch {epoch_id} ---")
    df_to_write = df.select("window.start", "window.end", "avg_er_wait_time_min") \
        .withColumnRenamed("start", "window_start") \
        .withColumnRenamed("end", "window_end")

    if not df_to_write.isEmpty():
        df_to_write.write \
            .jdbc(url=MYSQL_URL, table="er_wait_times", mode="append", properties=MYSQL_PROPERTIES)
        print("--- ER Wait Time Success ---")


def write_staffing_to_mysql(df, epoch_id):
    print(f"--- Writing Staffing Batch {epoch_id} ---")
    # UPDATED: Now includes day_of_week
    df_to_write = df.select("window.start", "day_of_week", "hour_of_day", "event_type", "count") \
        .withColumnRenamed("start", "window_start")

    if not df_to_write.isEmpty():
        df_to_write.write \
            .jdbc(url=MYSQL_URL, table="staffing_insights", mode="append", properties=MYSQL_PROPERTIES)
        print("--- Staffing Success ---")


def write_alerts_to_mysql(df, epoch_id):
    """
    NEW FUNCTION: "Signaling the need for more staff"
    Writes only when thresholds are crossed.
    """
    print(f"--- Writing ALERTS Batch {epoch_id} ---")
    # Prepare table structure: window_start, alert_message, severity
    df_to_write = df.select(
        col("window.start").alias("window_start"),
        concat(lit("High ER Wait Time: "), col("avg_er_wait_time_min"), lit(" mins")).alias("alert_message"),
        lit("CRITICAL").alias("severity")
    )

    if not df_to_write.isEmpty():
        df_to_write.write \
            .jdbc(url=MYSQL_URL, table="hospital_alerts", mode="append", properties=MYSQL_PROPERTIES)
        print("!!! ALERT GENERATED !!!")


def write_clean_data_to_mysql(df, epoch_id):
    print(f"--- Writing Clean Data Dump Batch {epoch_id} ---")
    df_to_write = df.drop("timestamp", "patient_id")

    if not df_to_write.isEmpty():
        df_to_write.write \
            .jdbc(url=MYSQL_URL, table="hospital_clean_events", mode="append", properties=MYSQL_PROPERTIES)
        print("--- Clean Data Dump Success ---")


def run_hospital_analytics_to_db():
    spark = SparkSession.builder \
        .appName("HospitalAnalyticsToMySQL_FINAL") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    print("Spark Session created. Connecting to Kafka...")

    # Schema matching your NiFi output
    nifi_schema = StructType([
        StructField("event_id", StringType()),
        StructField("patient_id", StringType(), True),
        StructField("PID", StringType(), True),
        StructField("event_timestamp", StringType()),
        # ADDED: Original admission date field
        StructField("original_admission_date", StringType(), True),
        StructField("event_type", StringType()),
        StructField("department", StringType()),
        StructField("bed_id", StringType()),
        StructField("wait_time_minutes", StringType()),
        StructField("patient_priority", StringType(), True),
        StructField("notes", StringType())
    ])

    kafka_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "localhost:9092") \
        .option("subscribe", "cleaned_occupancy_data") \
        .option("startingOffsets", "latest") \
        .load()

    # --- PARSING ---
    step1_df = kafka_df.selectExpr("CAST(value AS STRING)")
    step2_df = step1_df.select(from_json(col("value"), nifi_schema).alias("data"))
    step3_df = step2_df.select("data.*")

    step4_df = step3_df.withColumn("timestamp", to_timestamp(col("event_timestamp")))

    # 1. Fix Wait Time (Null -> 0, String -> Int)
    # 2. Fix PID (Remove ".0" from float strings)
    parsed_df = step4_df \
        .withColumn("wait_time_minutes", coalesce(col("wait_time_minutes").cast("double"), lit(0.0)).cast("int")) \
        .withColumn("PID", regexp_replace(col("PID"), "\\.0$", ""))

    # --- Analytics ---

    # 1. Bed Occupancy (Stateful)
    occupancy_events = parsed_df.withColumn("change",
                                            when(col("event_type") == "ADMISSION", 1)
                                            .when(col("event_type") == "DISCHARGE", -1)
                                            .when(col("event_type") == "TRANSFER", 1)
                                            .otherwise(0)
                                            )

    occupancy_counts = occupancy_events \
        .groupBy("department") \
        .agg((sum("change") + lit(50)).alias("current_bed_change"))

    # 2. ER Wait Time
    er_wait_times = parsed_df \
        .filter((col("department") == "ER") & (col("event_type") == "ADMISSION")) \
        .withWatermark("timestamp", "10 minutes") \
        .groupBy(window(col("timestamp"), "30 minutes", "5 minutes")) \
        .agg(
        coalesce(round(avg("wait_time_minutes"), 0), lit(0))
        .cast(IntegerType()).alias("avg_er_wait_time_min")
    )

    # 3. Staffing Insights (Updated for Day of Week)
    staffing_insights = parsed_df \
        .filter(col("event_type").isin("ADMISSION", "DISCHARGE", "TRANSFER")) \
        .withWatermark("timestamp", "10 minutes") \
        .groupBy(
        window(col("timestamp"), "1 hour"),
        dayofweek(col("timestamp")).alias("day_of_week"),  # NEW: Day of week (1=Sun, 2=Mon...)
        hour(col("timestamp")).alias("hour_of_day"),
        col("event_type")
    ) \
        .count()

    # 4. Alerts Logic (New!)
    # Filter ER wait times. If > 30 mins, generate an alert row.
    alert_stream = er_wait_times.filter(col("avg_er_wait_time_min") > 30)

    # --- Output Queries ---

    query_occupancy = occupancy_counts.writeStream \
        .outputMode("complete") \
        .foreachBatch(write_occupancy_to_mysql) \
        .start()

    query_er_wait = er_wait_times.writeStream \
        .outputMode("update") \
        .foreachBatch(write_wait_times_to_mysql) \
        .start()

    query_staffing = staffing_insights.writeStream \
        .outputMode("update") \
        .foreachBatch(write_staffing_to_mysql) \
        .start()

    query_alerts = alert_stream.writeStream \
        .outputMode("update") \
        .foreachBatch(write_alerts_to_mysql) \
        .start()

    query_clean_dump = parsed_df.writeStream \
        .outputMode("append") \
        .foreachBatch(write_clean_data_to_mysql) \
        .start()

    print("Analytics running... Check MySQL Workbench for data.")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    run_hospital_analytics_to_db()