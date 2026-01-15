#!/usr/bin/env python3
"""
Kafka Producer for replaying groundwater measurement data.
Reads Parquet files from HDFS and publishes events to Kafka topic.
"""

import os
import sys
import json
import time
from datetime import datetime
from pathlib import Path
import pandas as pd
import pyarrow.fs as fs
from kafka import KafkaProducer
from kafka.errors import KafkaError


def read_parquet_from_hdfs(hdfs_url: str, hdfs_path: str):
    """Read Parquet files from HDFS."""
    if hdfs_url.startswith('hdfs://'):
        hdfs_url = hdfs_url[7:]
    
    host_port = hdfs_url.split('/')[0]
    if ':' in host_port:
        host, port = host_port.split(':')
        port = int(port)
    else:
        host = host_port
        port = 8020  
    
    hdfs = fs.HadoopFileSystem(host=host, port=port)
    
    if hdfs_path.startswith('hdfs://'):
        uri_parts = hdfs_path.split('/', 3)
        if len(uri_parts) >= 4:
            hdfs_path_clean = '/' + uri_parts[3].rstrip('/')
        else:
            hdfs_path_clean = '/'
    else:
        hdfs_path_clean = hdfs_path.rstrip('/')
    
    print(f"Reading Parquet files from HDFS: {hdfs_path}")
    import pyarrow.parquet as pq
    
    selector = fs.FileSelector(hdfs_path_clean, recursive=True)
    file_infos = hdfs.get_file_info(selector)
    
    parquet_files = []
    if isinstance(file_infos, list):
        for file_info in file_infos:
            if file_info.type == fs.FileType.File and file_info.path.endswith('.parquet'):
                parquet_files.append(file_info.path)
    elif hasattr(file_infos, 'type'):
        if file_infos.type == fs.FileType.File and file_infos.path.endswith('.parquet'):
            parquet_files.append(file_infos.path)
    
    if not parquet_files:
        print(f"Error: No Parquet files found in {hdfs_path}")
        sys.exit(1)
    
    print(f"Found {len(parquet_files)} Parquet files")
    
    df_list = []
    for file_path in parquet_files:
        with hdfs.open_input_file(file_path) as f:
            df_list.append(pq.read_table(f).to_pandas())
    
    df = pd.concat(df_list, ignore_index=True)
    
    return df


def create_kafka_producer(broker: str):
    """Create Kafka producer."""
    return KafkaProducer(
        bootstrap_servers=[broker],
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        key_serializer=lambda k: k.encode('utf-8') if k else None,
        acks='all',
        retries=3,
        max_in_flight_requests_per_connection=1
    )


def row_to_event(row, topic: str):
    """Convert DataFrame row to Kafka event."""
    event = {
        'monitoringSiteIdentifier': str(row.get('monitoringSiteIdentifier', '')),
        'monitoringSiteIdentifierScheme': str(row.get('monitoringSiteIdentifierScheme', '')),
        'parameterWaterBodyCategory': str(row.get('parameterWaterBodyCategory', '')),
        'observedPropertyDeterminandCode': str(row.get('observedPropertyDeterminandCode', '')),
        'procedureAnalysedFraction': str(row.get('procedureAnalysedFraction', '')),
        'procedureAnalysedMedia': str(row.get('procedureAnalysedMedia', '')),
        'resultUom': str(row.get('resultUom', '')),
        'phenomenonTimeSamplingDate': str(row.get('phenomenonTimeSamplingDate', '')),
        'resultObservedValue': float(row.get('resultObservedValue', 0.0)),
        'metadata_versionId': str(row.get('metadata_versionId', '')),
        'metadata_beginLifeSpanVersion': str(row.get('metadata_beginLifeSpanVersion', '')),
        'metadata_statusCode': str(row.get('metadata_statusCode', '')),
        'metadata_observationStatus': str(row.get('metadata_observationStatus', '')),
        'UID': int(row.get('UID', 0)),
        'event_timestamp': datetime.now().isoformat(),
        'event_source': 'replay-producer'
    }
    
    key = str(row.get('monitoringSiteIdentifier', ''))
    
    return key, event


def main():
    kafka_broker = os.getenv('KAFKA_BROKER', 'kafka:29092')
    kafka_topic = os.getenv('KAFKA_TOPIC', 'groundwater-measurements')
    hdfs_namenode = os.getenv('HDFS_NAMENODE', 'hdfs://namenode:8020')
    hdfs_path = os.getenv('HDFS_PATH', f'{hdfs_namenode}/data/curated/')
    replay_speed = float(os.getenv('REPLAY_SPEED', '1.0'))  # 1x = real-time, 10x = 10x faster
    
    print("=" * 60)
    print("Kafka Replay Producer - Groundwater Measurements")
    print("=" * 60)
    print(f"Kafka Broker: {kafka_broker}")
    print(f"Kafka Topic: {kafka_topic}")
    print(f"HDFS Path: {hdfs_path}")
    print(f"Replay Speed: {replay_speed}x")
    print("=" * 60)
    
    try:
        df = read_parquet_from_hdfs(hdfs_namenode, hdfs_path)
        print(f"\nLoaded {len(df)} records from HDFS")
    except Exception as e:
        print(f"Error reading from HDFS: {e}")
        sys.exit(1)
    
    if 'phenomenonTimeSamplingDate' in df.columns:
        df['timestamp'] = pd.to_datetime(df['phenomenonTimeSamplingDate'], errors='coerce')
        df = df.sort_values('timestamp').reset_index(drop=True)
        print("Sorted by timestamp")
    
    try:
        producer = create_kafka_producer(kafka_broker)
        print(f"\nConnected to Kafka broker: {kafka_broker}")
    except Exception as e:
        print(f"Error connecting to Kafka: {e}")
        sys.exit(1)
    
    base_delay = 1.0 / replay_speed  # seconds between messages
    
    print(f"\nStarting to publish events...")
    print(f"Delay between messages: {base_delay:.3f} seconds")
    print("Press Ctrl+C to stop\n")
    
    published = 0
    errors = 0
    start_time = time.time()
    
    try:
        for idx, row in df.iterrows():
            try:
                key, event = row_to_event(row, kafka_topic)
                
                # Send to Kafka
                future = producer.send(
                    kafka_topic,
                    key=key,
                    value=event
                )

                published += 1
                if published % 100 == 0:
                    elapsed = time.time() - start_time
                    rate = published / elapsed if elapsed > 0 else 0
                    print(f"Published {published}/{len(df)} events ({rate:.1f} events/sec)")
                
                if replay_speed > 0:
                    time.sleep(base_delay)
                
            except KafkaError as e:
                errors += 1
                print(f"Kafka error: {e}")
                if errors > 10:
                    print("Too many errors, stopping...")
                    break
            except Exception as e:
                errors += 1
                print(f"Error processing row {idx}: {e}")
                if errors > 10:
                    print("Too many errors, stopping...")
                    break
        
        producer.flush()
        
        elapsed = time.time() - start_time
        rate = published / elapsed if elapsed > 0 else 0
        
        print("\n" + "=" * 60)
        print("Publishing complete!")
        print("=" * 60)
        print(f"Published: {published} events")
        print(f"Errors: {errors}")
        print(f"Total time: {elapsed:.2f} seconds")
        print(f"Average rate: {rate:.2f} events/sec")
        
    except KeyboardInterrupt:
        print("\n\nInterrupted by user")
        producer.flush()
        print(f"Published {published} events before interruption")
    finally:
        producer.close()
        print("Producer closed")


if __name__ == '__main__':
    main()
