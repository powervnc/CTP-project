from datetime import datetime
from delta import *
import pyspark.sql
from pyspark.sql.types import DatetimeType, FloatType, ShortType, StructType, StructField, StringType, IntegerType, DoubleType, BooleanType
import socket
from _socket import SO_REUSEADDR, SOL_SOCKET
import os

def parseData(buf):
    data_to_write = []
    for line in buf.split("\n")[1:]:
        row = line.split(",")
        if buf[0] == 'P':
            row[1] = row[1] if row[1] != "?" else None
            row[2] = int(row[2])
            row[3] = row[3] == 's'
            row[5] = float(row[5])
            row[6] = float(row[6])
            row[7] = int(row[7])
            row[8] = int(row[8])
            row[9] = float(row[9])
        else:
            row[1] = row[1] if row[1] != "?" else None
            row[2] = int(row[2])
            row[4] = float(row[4])
            row[5] = int(row[5])
            row[6] = float(row[6])
        data_to_write.append(tuple(row))
    print(f"writing {data_to_write if len(data_to_write) != 0 else "nothing"}")
    return data_to_write, buf[0] == 'P'

def main():
    position_path = "data/position"
    postition_schema = StructType([
        StructField("line", StringType(), nullable=False),
        StructField("headsign", StringType(), nullable=True),
        StructField("bus", IntegerType(), nullable=False),
        StructField("is_stopped", BooleanType(), nullable=False),
        StructField("stop", StringType(), nullable=False),
        StructField("latitude", DoubleType(), nullable=False),
        StructField("longitude", DoubleType(), nullable=False),
        StructField("velocity", ShortType(), nullable=False),
        StructField("time_since_start", IntegerType(), nullable=False),
        StructField("timestamp", FloatType(), nullable=False),
    ])
    
    trip_update_path = "data/trip_update"
    trip_update_schema = StructType([
        StructField("line", StringType(), nullable=False),
        StructField("headsign", StringType(), nullable=True),
        StructField("bus", IntegerType(), nullable=False),
        StructField("next_stop", StringType(), nullable=False),
        StructField("eta", FloatType(), nullable=False),
        StructField("stops_left", ShortType(), nullable=False),
        StructField("timestamp", FloatType(), nullable=False),
    ])
    print("Starting server")

    builder = pyspark.sql.SparkSession.builder.appName("MyApp")     \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    spark = configure_spark_with_delta_pip(builder).getOrCreate()

    if not os.path.isdir(position_path):
        spark.createDataFrame([], postition_schema).write.format("delta").save(position_path)
    if not os.path.isdir(trip_update_path):
        spark.createDataFrame([], trip_update_schema).write.format("delta").save(trip_update_path)

    print("Started server")
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s_sock:
        s_sock.setsockopt(SOL_SOCKET, SO_REUSEADDR, 1)
        s_sock.bind((socket.gethostname(), 8080))
        s_sock.listen()
        print(f"Started server at {socket.gethostname()}:8080")
        while True:
            (c_sock, address) = s_sock.accept()
            print(f"Client connected from address: {address}")
            with c_sock:
                data = c_sock.recv(1 << 20).decode()
                print(f"Received message of size: {len(data)}")
                result, is_position = parseData(data)
                df = spark.createDataFrame(result, postition_schema if is_position else trip_update_schema)
                df.write.format("delta").mode("append").save(position_path if is_position else trip_update_path)



if __name__ == '__main__':
    main()

