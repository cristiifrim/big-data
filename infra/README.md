# Infrastructure Setup

This directory contains the Docker Compose configuration for the Groundwater Quality Analytics & Prediction Platform.

## Prerequisites

- Docker Desktop (Windows/Mac) or Docker Engine (Linux)
- Docker Compose v3.8 or higher
- At least 8GB RAM available for Docker
- At least 20GB free disk space

## Services

The platform consists of the following services:

### Core Infrastructure
- **HDFS Namenode** - Port 9870 (Web UI), 8020 (HDFS RPC protocol)
- **HDFS Datanode** - Port 9864 (Web UI)
- **Spark Master** - Port 8080 (Web UI), 7077 (Spark protocol)
- **Spark Worker 1** - Port 8081 (Web UI)
- **Spark Worker 2** - Port 8082 (Web UI)
- **Zookeeper** - Port 2181
- **Kafka** - Port 9092
- **PostgreSQL** - Port 5433 (mapped from container port 5432)
- **Grafana** - Port 3000 (admin/admin)
- **ASP.NET Core API** - Port 5000

### Optional Services (Manual Profile)
- **Spark Driver Container** - Debian-based container with Python dependencies (numpy, pandas, scikit-learn) and Spark client tools. Used for submitting Spark jobs to the cluster.
- **Ingestion Service** - Uploads CSV to HDFS
- **ML Training Service** - Trains ML models
- **Kafka Producer** - Replays data to Kafka

## Startup Instructions

### Start All Core Services

```bash
cd infra
docker-compose up -d
```

This will start all core infrastructure services (HDFS, Spark, Kafka, PostgreSQL, Grafana, API).

### Start with Optional Services

```bash
docker-compose --profile manual up -d
```

**Important:** The `spark-driver` container is required for submitting Spark jobs. Start it separately:

```bash
docker-compose --profile manual up -d spark-driver
```

The `spark-driver` container:
- Uses Debian (not Alpine) for faster Python package installation
- Contains Java 11 (required for Spark 3.3.0)
- Has all Python ML dependencies pre-installed (numpy, pandas, scikit-learn, joblib, pyarrow)
- Includes Hadoop client libraries for HDFS access
- Submits jobs to Spark master over the network

### Start Specific Services

```bash
# Start only infrastructure
docker-compose up -d namenode datanode spark-master spark-worker-1 spark-worker-2 zookeeper kafka postgres grafana

# Start API
docker-compose up -d api
```

## Service URLs

Once services are running, access them at:

- **HDFS Namenode Web UI**: http://localhost:9870
- **Spark Master Web UI**: http://localhost:8080
- **Spark Worker 1 Web UI**: http://localhost:8081
- **Spark Worker 2 Web UI**: http://localhost:8082
- **Grafana**: http://localhost:3000 (admin/admin)
- **API Swagger**: http://localhost:5000/swagger
- **PostgreSQL**: localhost:5433 (user: postgres, password: postgres, database: groundwater)

## Health Checks

### Check Service Status

```bash
docker-compose ps
```

### Check Service Logs

```bash
# All services
docker-compose logs -f

# Specific service
docker-compose logs -f spark-master
docker-compose logs -f namenode
docker-compose logs -f postgres
```

### Test HDFS

```bash
# Access HDFS shell
docker exec -it namenode bash
hdfs dfs -ls /

# Or from host
docker exec namenode hdfs dfs -ls /
```

### Test Spark

```bash
# Access Spark shell (from spark-driver container)
docker exec -it spark-driver bash
${SPARK_HOME}/bin/spark-submit --version

# Or check Spark master UI
# http://localhost:8080
```

### Test Kafka

```bash
# List topics
docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list

# Create topic
docker exec kafka kafka-topics --bootstrap-server localhost:9092 --create --topic groundwater-measurements --partitions 3 --replication-factor 1
```

### Test PostgreSQL

```bash
# Connect to PostgreSQL
docker exec -it postgres psql -U postgres -d groundwater

# Or from host (if psql installed)
psql -h localhost -p 5433 -U postgres -d groundwater
```

## Shutdown Instructions

### Stop All Services

```bash
docker-compose down
```

### Stop and Remove Volumes (WARNING: Deletes all data)

```bash
docker-compose down -v
```

### Stop Specific Services

```bash
docker-compose stop spark-master
docker-compose stop api
```

## Troubleshooting

### Port Conflicts

If you encounter port conflicts:

1. Check what's using the port:
   ```bash
   # Windows
   netstat -ano | findstr :8080
   
   # Linux/Mac
   lsof -i :8080
   ```

2. Modify port mappings in `docker-compose.yml` if needed

### Out of Memory

If services fail to start due to memory:

1. Increase Docker memory limit in Docker Desktop settings
2. Reduce Spark worker memory in `docker-compose.yml`:
   ```yaml
   SPARK_WORKER_MEMORY: 1g
   ```

### HDFS Not Accessible

1. Wait for namenode to fully start (check logs)
2. Ensure datanode is connected:
   ```bash
   docker-compose logs datanode
   ```

### Spark Workers Not Connecting

1. Check Spark master logs:
   ```bash
   docker-compose logs spark-master
   ```

2. Verify workers can reach master:
   ```bash
   docker exec spark-worker-1 ping spark-master
   ```

### Kafka Connection Issues

1. Ensure Zookeeper is running first
2. Check Kafka logs:
   ```bash
   docker-compose logs kafka
   ```

## Data Persistence

All data is stored in Docker volumes:

- `namenode-data` - HDFS metadata
- `datanode-data` - HDFS data blocks
- `spark-master-data` - Spark master state
- `spark-worker-*-data` - Spark worker state
- `postgres-data` - PostgreSQL database
- `grafana-data` - Grafana dashboards and config

To backup data, export volumes:

```bash
docker run --rm -v groundwater_namenode-data:/data -v $(pwd):/backup alpine tar czf /backup/namenode-backup.tar.gz /data
```

## Network

All services are on the `bigdata-network` bridge network. Services can communicate using their container names as hostnames (e.g., `postgres`, `kafka`, `namenode`).
