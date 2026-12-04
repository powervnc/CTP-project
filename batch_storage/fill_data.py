from delta import *
import pyspark.sql
from pyspark.sql.types import FloatType, ShortType, StructType, StructField, IntegerType, LongType, DoubleType, BooleanType, ByteType
from kafka import KafkaConsumer
import json
import os
import threading


def write_trip_updates(spark, trip_update_consumer, trip_update_schema, trip_update_path):
    '''
    Read trip updates from Kafka and append them to Delta in BATCHES. 
    We commit the Kafka offsets only after the batch was successfully written
    '''
    while True:
        messages_by_partition = trip_update_consumer.poll(timeout_ms=1000, max_records=1000) # poll just gets all the unread messages from kafka
        rows = []
        for messages in messages_by_partition.values(): #grab each unread message and add it to a list in order to create a single data frame. 
            for msg in messages:
                content = msg.value
                rows.append((
                    int(content["route_id"]),
                    int(content["vehicle_id"]),
                    int(content["stops"][0]["stop_id"]),
                    int(content["stops"][0]["arrival_time"]),
                    int(len(content["stops"])),
                    int(content["ts"])
                ))

        if rows:
            df = spark.createDataFrame(rows, trip_update_schema)
            df.write.format("delta").mode("append").save(trip_update_path)
            trip_update_consumer.commit() # tell kafka where to resume next


def write_vehicle_positions(spark, vehicle_position_consumer, vehicle_position_schema, vehicle_position_path):
    '''
    Read trip updates from Kafka and append them to Delta in batches. 
    We commit the Kafka offsets only after the batch was successfully written
    '''
    while True:
        messages_by_partition = vehicle_position_consumer.poll(timeout_ms=1000, max_records=1000)
        rows = []
        for messages in messages_by_partition.values():
            for msg in messages:
                content = msg.value
                rows.append((
                    int(content["route_id"]),
                    int(content["vehicle_id"]),
                    int(content["stop_id"]),
                    content["status"] == "STOPPED_AT",
                    float(content["lat"]),
                    float(content["lon"]),
                    float(content["bearing"]),
                    int(float(content["speed_ms"])),
                    int(content["ts"])
                ))

        if rows:
            df = spark.createDataFrame(rows, vehicle_position_schema)
            df.write.format("delta").mode("append").save(vehicle_position_path)
            vehicle_position_consumer.commit()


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
    vehicle_position_path = "data/position"
    vehicle_position_schema = StructType([
        StructField("route_id", ShortType(), nullable=False),
        StructField("vehicle_id", ShortType(), nullable=False),
        StructField("stop_id", ShortType(), nullable=False),
        StructField("is_stopped", BooleanType(), nullable=False),
        StructField("latitude", DoubleType(), nullable=False),
        StructField("longitude", DoubleType(), nullable=False),
        StructField("bearing", DoubleType(), nullable=False),
        StructField("velocity", ShortType(), nullable=False),
        StructField("timestamp", LongType(), nullable=False),
    ])
    
    trip_update_path = "data/trip_update"
    trip_update_schema = StructType([
        StructField("route_id", ShortType(), nullable=False),
        StructField("vehicle_id", ShortType(), nullable=False),
        StructField("next_stop_id", ShortType(), nullable=False),
        StructField("eta", LongType(), nullable=False),
        StructField("stops_left", ByteType(), nullable=False),
        StructField("timestamp", LongType(), nullable=False),
    ])
    print("Starting server")

    builder = pyspark.sql.SparkSession.builder.appName("MyApp")     \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    spark = configure_spark_with_delta_pip(builder).getOrCreate()

    if not os.path.isdir(vehicle_position_path):
        spark.createDataFrame([], vehicle_position_schema).write.format("delta").save(vehicle_position_path)
    if not os.path.isdir(trip_update_path):
        spark.createDataFrame([], trip_update_schema).write.format("delta").save(trip_update_path)

    bootstrap_servers = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092") 
    trip_update_consumer = KafkaConsumer(
        "trip_updates", 
        bootstrap_servers=bootstrap_servers,
        group_id="group", 
        enable_auto_commit=False,
        value_deserializer=lambda msg: json.loads(msg.decode("utf-8"))
    ) 
    vehicle_position_consumer = KafkaConsumer(
        "vehicle_positions", 
        bootstrap_servers=bootstrap_servers,
        group_id="group", 
        enable_auto_commit=False,
        value_deserializer=lambda msg: json.loads(msg.decode("utf-8"))
    )
 
    t = threading.Thread(target=write_trip_updates, args=(spark, trip_update_consumer, trip_update_schema, trip_update_path))
    t.start()
    write_vehicle_positions(spark, vehicle_position_consumer, vehicle_position_schema, vehicle_position_path)           

if __name__ == '__main__':
    main()

