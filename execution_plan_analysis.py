from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.functions import broadcast
import random

# =====================================================
# CREATE SPARK SESSION
# =====================================================

spark = SparkSession.builder \
    .appName("StreamPulse-PlanAudit") \
    .master("local[*]") \
    .config("spark.driver.memory", "2g") \
    .config("spark.sql.shuffle.partitions", "200") \
    .config("spark.sql.adaptive.enabled", "false") \
    .config("spark.sql.autoBroadcastJoinThreshold", "-1") \
    .getOrCreate()

print("✅ Spark Session Created")

# =====================================================
# GENERATE DATA
# =====================================================

random.seed(42)

# EVENTS TABLE
events_data = []

for i in range(500000):
    events_data.append((
        f"EVT-{i+1:07d}",
        f"USR-{random.randint(1, 100000):06d}",
        f"TRK-{random.randint(1, 50000):06d}",
        f"ART-{random.randint(1, 5000):05d}",
        random.randint(10, 300),
        random.choice([True, False]),
        random.choice(["mobile", "desktop", "smart_speaker", "tablet"]),
        random.choice(["free", "premium"]),
        f"202{random.randint(3,4)}-{random.randint(1,12):02d}-{random.randint(1,28):02d}",
    ))

events = spark.createDataFrame(
    events_data,
    [
        "event_id",
        "user_id",
        "track_id",
        "artist_id",
        "duration_sec",
        "completed",
        "device",
        "tier",
        "event_date"
    ]
).withColumn(
    "event_date",
    col("event_date").cast("date")
).withColumn(
    "year",
    year(col("event_date"))
).withColumn(
    "month",
    month(col("event_date"))
)

events.write.mode("overwrite") \
    .partitionBy("year") \
    .parquet("audit_data/events")

# ARTISTS TABLE
artist_data = [
    (
        f"ART-{i+1:05d}",
        f"Artist {i+1}",
        random.choice(["Pop", "Rock", "Hip-Hop", "Jazz", "Electronic"]),
        random.choice(["US", "UK", "KR", "JP", "DE"])
    )
    for i in range(5000)
]

artists = spark.createDataFrame(
    artist_data,
    ["artist_id", "name", "genre", "country"]
)

artists.write.mode("overwrite") \
    .parquet("audit_data/artists")

# TRACKS TABLE
track_data = [
    (
        f"TRK-{i+1:06d}",
        f"Track {i+1}",
        f"ART-{random.randint(1,5000):05d}",
        random.randint(60,400),
        random.randint(2018,2024)
    )
    for i in range(50000)
]

tracks = spark.createDataFrame(
    track_data,
    [
        "track_id",
        "title",
        "artist_id",
        "track_duration",
        "release_year"
    ]
)

tracks.write.mode("overwrite") \
    .parquet("audit_data/tracks")

# RELOAD DATA
events = spark.read.parquet("audit_data/events")
artists = spark.read.parquet("audit_data/artists")
tracks = spark.read.parquet("audit_data/tracks")

print(f"Events: {events.count()}")
print(f"Artists: {artists.count()}")
print(f"Tracks: {tracks.count()}")

# =====================================================
# QUERY 1
# =====================================================

q1 = events.filter(col("year") == 2024) \
    .filter(col("completed") == True) \
    .select("event_id", "user_id", "duration_sec")

print("\n==============================")
print("QUERY 1")
print("==============================")

q1.explain(mode="formatted")

# =====================================================
# QUERY 2
# =====================================================

q2 = events.join(artists, "artist_id") \
    .filter(col("year") == 2024) \
    .select("event_id", "name", "genre", "duration_sec")

print("\n==============================")
print("QUERY 2")
print("==============================")

q2.explain(mode="formatted")

# =====================================================
# QUERY 3
# =====================================================

q3 = events.join(tracks, "track_id") \
    .join(artists, "artist_id") \
    .filter(col("year") == 2024) \
    .filter(col("genre") == "Pop") \
    .groupBy("name") \
    .agg(
        count("*").alias("play_count"),
        avg("duration_sec").alias("avg_duration")
    )

print("\n==============================")
print("QUERY 3")
print("==============================")

q3.explain(mode="formatted")

# =====================================================
# QUERY 4
# =====================================================

enriched = events.join(artists, "artist_id") \
    .filter(col("year") == 2024)

print("\n==============================")
print("QUERY 4A")
print("==============================")

q4a = enriched.groupBy("genre") \
    .agg(count("*").alias("plays"))

q4a.explain(mode="formatted")

print("\n==============================")
print("QUERY 4B")
print("==============================")

q4b = enriched.groupBy("device") \
    .agg(avg("duration_sec").alias("avg_dur"))

q4b.explain(mode="formatted")

# =====================================================
# QUERY 5
# =====================================================

popular = events.groupBy("track_id") \
    .agg(count("*").alias("play_count")) \
    .filter(col("play_count") > 10)

q5 = events.join(popular, "track_id") \
    .select(
        "event_id",
        "user_id",
        "track_id",
        "play_count"
    )

print("\n==============================")
print("QUERY 5")
print("==============================")

q5.explain(mode="formatted")

# =====================================================
# OPTIMIZED QUERY EXAMPLES
# =====================================================

print("\n==============================")
print("OPTIMIZED QUERY 2")
print("==============================")

q2_optimized = events \
    .filter(col("year") == 2024) \
    .join(broadcast(artists), "artist_id") \
    .select("event_id", "name", "genre", "duration_sec")

q2_optimized.explain(mode="formatted")

spark.stop()