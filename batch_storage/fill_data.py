from delta import *
import pyspark.sql
from pyspark.sql.types import FloatType, ShortType, StructType, StructField, IntegerType, LongType, DoubleType, BooleanType, ByteType, StringType
from kafka import KafkaConsumer
import json
import os
import threading


START_TIME_PLACEHOLDER = "__MISSING_START_TIME__"


VEHICLE_POSITION_SCHEMA = StructType([
    StructField("route_id", ShortType(), nullable=False),
    StructField("vehicle_id", ShortType(), nullable=False),
    StructField("stop_id", ShortType(), nullable=False),
    StructField("is_stopped", BooleanType(), nullable=False),
    StructField("latitude", DoubleType(), nullable=False),
    StructField("longitude", DoubleType(), nullable=False),
    StructField("bearing", DoubleType(), nullable=False),
    StructField("velocity", ShortType(), nullable=False),
    StructField("timestamp", LongType(), nullable=False),
    StructField("trip_id", StringType(), nullable=False),
    StructField("start_date", StringType(), nullable=False),
    StructField("start_time", StringType(), nullable=False),
    StructField("stop_sequence", IntegerType(), nullable=False),
])


TRIP_UPDATE_SCHEMA = StructType([
    StructField("route_id", ShortType(), nullable=False),
    StructField("vehicle_id", ShortType(), nullable=False),
    StructField("next_stop_id", ShortType(), nullable=False),
    StructField("eta", LongType(), nullable=False),
    StructField("stops_left", ByteType(), nullable=False),
    StructField("timestamp", LongType(), nullable=False),
    StructField("trip_id", StringType(), nullable=False),
    StructField("start_date", StringType(), nullable=False),
    StructField("start_time", StringType(), nullable=False),
    StructField("stop_sequence", IntegerType(), nullable=False),
])


def numeric_ids(content, stop_id):
    """Convert feed IDs to values that fit the Delta tables' ShortType columns."""
    try:
        identifiers = (int(content.get("route_id")), int(content.get("vehicle_id")), int(stop_id))
    except (TypeError, ValueError):
        return None
    if all(-32768 <= identifier <= 32767 for identifier in identifiers):
        return identifiers
    return None


def write_trip_updates(spark, trip_update_consumer, trip_update_schema, trip_update_path):
    '''
    Read trip updates from Kafka and append them to Delta in BATCHES. 
    We commit the Kafka offsets only after the batch was successfully written
    '''
    while True:
        messages_by_partition = trip_update_consumer.poll(timeout_ms=1000, max_records=1000) # poll just gets all the unread messages from kafka
        if not messages_by_partition:
            continue

        rows = []
        for messages in messages_by_partition.values(): #grab each unread message and add it to a list in order to create a single data frame. 
            for msg in messages:
                content = msg.value
                stops = content.get("stops") or []
                if not content.get("trip_id") or not content.get("start_date") or not stops:
                    print("Skipping trip update without trip ID, service date, or stops")
                    continue
                next_stop = stops[0]
                if next_stop["arrival_time"] is None:
                    print("Skipping trip update without an arrival ETA")
                    continue
                identifiers = numeric_ids(content, next_stop.get("stop_id"))
                if identifiers is None:
                    print("Skipping trip update with an invalid route, vehicle, or stop ID")
                    continue
                rows.append((
                    *identifiers,
                    int(next_stop["arrival_time"]),
                    len(stops),
                    int(content["ts"]),
                    content["trip_id"],
                    content["start_date"],
                    content.get("start_time") or START_TIME_PLACEHOLDER,
                    next_stop["stop_sequence"],
                ))

        if rows:
            df = spark.createDataFrame(rows, trip_update_schema)
            # One file per batch: otherwise Spark writes one tiny file per CPU core
            (df.coalesce(1).write.format("delta").option("mergeSchema", "true").mode("append").save(trip_update_path))
        trip_update_consumer.commit()  # Tell Kafka where to resume next.


def write_vehicle_positions(spark, vehicle_position_consumer, vehicle_position_schema, vehicle_position_path):
    '''
    Read trip updates from Kafka and append them to Delta in batches. 
    We commit the Kafka offsets only after the batch was successfully written
    '''
    while True:
        messages_by_partition = vehicle_position_consumer.poll(timeout_ms=1000, max_records=1000)
        if not messages_by_partition:
            continue

        rows = []
        for messages in messages_by_partition.values():
            for msg in messages:
                content = msg.value
                if not content.get("trip_id") or not content.get("start_date"):
                    print("Skipping vehicle position without trip ID or service date")
                    continue
                identifiers = numeric_ids(content, content.get("stop_id"))
                if identifiers is None:
                    print("Skipping vehicle position with an invalid route, vehicle, or stop ID")
                    continue
                rows.append((
                    *identifiers,
                    content["status"] == "STOPPED_AT",
                    float(content["lat"]),
                    float(content["lon"]),
                    float(content["bearing"]),
                    int(float(content["speed_ms"])),
                    int(content["ts"]),
                    content["trip_id"],
                    content["start_date"],
                    content.get("start_time") or START_TIME_PLACEHOLDER,
                    content["stop_sequence"],
                ))

        if rows:
            df = spark.createDataFrame(rows, vehicle_position_schema)
            (df.coalesce(1).write.format("delta").option("mergeSchema", "true")
             .mode("append").save(vehicle_position_path))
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
    
    trip_update_path = "data/trip_update"
    print("Starting server")

    builder = pyspark.sql.SparkSession.builder.appName("MyApp")     \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    spark = configure_spark_with_delta_pip(builder).getOrCreate()

    if not os.path.isdir(vehicle_position_path):
        spark.createDataFrame([], VEHICLE_POSITION_SCHEMA).write.format("delta").save(vehicle_position_path)
    if not os.path.isdir(trip_update_path):
        spark.createDataFrame([], TRIP_UPDATE_SCHEMA).write.format("delta").save(trip_update_path)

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
 
    t = threading.Thread(target=write_trip_updates, args=(spark, trip_update_consumer, TRIP_UPDATE_SCHEMA, trip_update_path))
    t.start()
    write_vehicle_positions(spark, vehicle_position_consumer, VEHICLE_POSITION_SCHEMA, vehicle_position_path)

if __name__ == '__main__':
    main()

