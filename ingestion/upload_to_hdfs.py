#!/usr/bin/env python3
"""
Upload CSV file to HDFS raw zone.
This script reads the processed_large_dataset.csv and uploads it to HDFS.
"""

import os
import sys
from pathlib import Path

try:
    from hdfs3 import HDFileSystem
except ImportError:
    try:
        import pyarrow.fs as fs
    except ImportError:
        print("Error: Neither hdfs3 nor pyarrow is installed.")
        print("Install one of them: pip install hdfs3 or pip install pyarrow")
        sys.exit(1)


def upload_with_hdfs3(hdfs_url: str, local_file: str, hdfs_path: str):
    """Upload file using hdfs3 library."""
    hdfs = HDFileSystem(host=hdfs_url.split('://')[1].split(':')[0],
                        port=int(hdfs_url.split(':')[-1].split('/')[0]))
    
    hdfs_dir = os.path.dirname(hdfs_path)
    if not hdfs.exists(hdfs_dir):
        hdfs.mkdir(hdfs_dir)
    
    print(f"Uploading {local_file} to {hdfs_path}...")
    with open(local_file, 'rb') as local_f:
        with hdfs.open(hdfs_path, 'wb') as hdfs_f:
            hdfs_f.write(local_f.read())
    
    print(f"Successfully uploaded to {hdfs_path}")
    hdfs.close()


def upload_with_pyarrow(hdfs_url: str, local_file: str, hdfs_path: str):
    """Upload file using pyarrow library."""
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
    
    hdfs_dir = os.path.dirname(hdfs_path)
    try:
        hdfs.get_file_info(hdfs_dir)
    except (FileNotFoundError, OSError):
        try:
            hdfs.create_dir(hdfs_dir, recursive=True)
        except Exception as e:
            print(f"Note: Could not create directory {hdfs_dir}: {e}")
    
    print(f"Uploading {local_file} to {hdfs_path}...")
    with open(local_file, 'rb') as local_f:
        with hdfs.open_output_stream(hdfs_path) as hdfs_f:
            hdfs_f.write(local_f.read())
    
    print(f"Successfully uploaded to {hdfs_path}")


def main():
    hdfs_namenode = os.getenv('HDFS_NAMENODE', 'hdfs://namenode:8020')
    local_csv = os.getenv('CSV_FILE', '/opt/data/processed_large_dataset.csv')
    hdfs_path = os.getenv('HDFS_PATH', '/data/raw/processed_large_dataset.csv')
    
    if not os.path.exists(local_csv):
        print(f"Error: Local file not found: {local_csv}")
        sys.exit(1)
    
    print(f"HDFS Namenode: {hdfs_namenode}")
    print(f"Local CSV: {local_csv}")
    print(f"HDFS Path: {hdfs_path}")
    
    try:
        from hdfs3 import HDFileSystem
        upload_with_hdfs3(hdfs_namenode, local_csv, hdfs_path)
    except ImportError:
        try:
            import pyarrow.fs as fs
            upload_with_pyarrow(hdfs_namenode, local_csv, hdfs_path)
        except ImportError:
            print("Error: No HDFS library available. Install hdfs3 or pyarrow.")
            sys.exit(1)
        except Exception as e:
            print(f"Error uploading with pyarrow: {e}")
            sys.exit(1)
    except Exception as e:
        print(f"Error uploading with hdfs3: {e}")
        try:
            import pyarrow.fs as fs
            upload_with_pyarrow(hdfs_namenode, local_csv, hdfs_path)
        except Exception as e2:
            print(f"Error uploading with pyarrow: {e2}")
            sys.exit(1)


if __name__ == '__main__':
    main()
