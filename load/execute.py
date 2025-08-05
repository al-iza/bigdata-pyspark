import os
import sys
import psycopg2
from pyspark.sql import SparkSession

def create_spark_session():
    return SparkSession.builder.appName("ETL Load").getOrCreate()

def create_tables():
    conn = None
    try:
        conn = psycopg2.connect(
            dbname="postgres",
            user="postgres",
            password="9866296762",
            host="localhost",
            port="5432"
        )
        cur = conn.cursor()
        queries = [
            """
            CREATE TABLE IF NOT EXISTS artists (
                id TEXT PRIMARY KEY,
                name TEXT,
                genres TEXT[]
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS tracks (
                id TEXT PRIMARY KEY,
                name TEXT,
                duration INT,
                artist_id TEXT
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS recommendations (
                id TEXT PRIMARY KEY,
                recommendations TEXT[]
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS master_table (
                id TEXT,
                name TEXT,
                duration INT,
                artist_id TEXT,
                artist_name TEXT,
                genres TEXT[],
                recommendations TEXT[]
            )
            """
        ]
        for query in queries:
            cur.execute(query)
        conn.commit()
        cur.close()
    except Exception as e:
        print("DB Error:", e)
    finally:
        if conn:
            conn.close()

def load_to_postgres(spark, transformed_dir):
    jdbc_url = "jdbc:postgresql://localhost:5432/postgres"
    properties = {
        "user": "postgres",
        "password": "9866296762",
        "driver": "org.postgresql.Driver"
    }

    data = [
        ("artists_parquet", "artists", "overwrite"),
        ("tracks_parquet", "tracks", "overwrite"),
        ("recommendations_parquet", "recommendations", "overwrite"),
        ("master_table", "master_table", "append")
    ]

    for folder, table, mode in data:
        df = spark.read.parquet(os.path.join(transformed_dir, folder))
        df.write.jdbc(url=jdbc_url, table=table, mode=mode, properties=properties)


if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: python load/execute.py <input_dir>")
        sys.exit(1)

    input_dir = sys.argv[1]

    if not os.path.exists(input_dir):
        print(f"Error: Input directory ({input_dir}) does not exist")
        sys.exit(1)

    spark = create_spark_session()
    create_tables()
    load_to_postgres(spark, input_dir)
    print("Load stage completed")