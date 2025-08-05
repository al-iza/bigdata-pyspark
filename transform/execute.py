from pyspark.sql import SparkSession
from pyspark.sql.functions import explode, col
from pyspark.sql.types import *

def create_spark_session():
    return SparkSession.builder.appName("ETL Pipeline").getOrCreate()

def clean_and_save(spark, input_dir, output_dir):
    artist_schema = StructType([
        StructField("id", StringType(), True),
        StructField("name", StringType(), True),
        StructField("genres", ArrayType(StringType()), True)
    ])

    track_schema = StructType([
        StructField("id", StringType(), True),
        StructField("name", StringType(), True),
        StructField("duration", IntegerType(), True),
        StructField("id_artists", ArrayType(StringType()), True)
    ])

    recommendation_schema = StructType([
        StructField("id", StringType(), True),
        StructField("recommendations", ArrayType(StringType()), True)
    ])

    artists_df = spark.read.csv(f"{input_dir}/artists.csv", schema=artist_schema, header=True)
    tracks_df = spark.read.csv(f"{input_dir}/tracks.csv", schema=track_schema, header=True)
    recommendations_df = spark.read.json(f"{input_dir}/fixed_da.json", schema=recommendation_schema)

    artists_df = artists_df.dropDuplicates(["id"]).filter(col("id").isNotNull())
    tracks_df = tracks_df.dropDuplicates(["id"]).filter(col("id").isNotNull())
    recommendations_df = recommendations_df.dropDuplicates(["id"]).filter(col("id").isNotNull())

    artists_df.write.parquet(f"{output_dir}/artists_parquet")
    tracks_df.write.parquet(f"{output_dir}/tracks_parquet")
    recommendations_df.write.parquet(f"{output_dir}/recommendations_parquet")

    return artists_df, tracks_df, recommendations_df

def create_master_table(output_dir, artists_df, tracks_df, recommendations_df):
    exploded_tracks_df = tracks_df.withColumn("artist_id", explode(col("id_artists")))

    joined_df = exploded_tracks_df.join(
        artists_df,
        exploded_tracks_df["artist_id"] == artists_df["id"],
        "left"
    ).drop(artists_df["id"])

    master_df = joined_df.join(
        recommendations_df,
        joined_df["id"] == recommendations_df["id"],
        "left"
    ).drop(recommendations_df["id"])

    master_df.write.parquet(f"{output_dir}/master_table")

def create_additional_datasets(output_dir, artists_df, tracks_df, recommendations_df):
    recommendations_df.withColumn("recommended_id", explode(col("recommendations"))) \
        .write.parquet(f"{output_dir}/exploded_recommendations")

    tracks_df.select("id", explode("id_artists").alias("artist_id")) \
        .write.parquet(f"{output_dir}/track_artist_map")

    tracks_df.select("id", "name", "duration") \
        .write.parquet(f"{output_dir}/track_metadata")

    artists_df.select("id", "name") \
        .write.parquet(f"{output_dir}/artist_metadata")

if __name__ == "__main__":
    import sys
    if len(sys.argv) < 3:
        print("Error: Provide input and output directories")
        sys.exit(1)

    input_dir = sys.argv[1]
    output_dir = sys.argv[2]

    spark = create_spark_session()
    artists_df, tracks_df, recommendations_df = clean_and_save(spark, input_dir, output_dir)
    create_master_table(output_dir, artists_df, tracks_df, recommendations_df)
    create_additional_datasets(output_dir, artists_df, tracks_df, recommendations_df)