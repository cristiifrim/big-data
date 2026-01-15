FROM python:3.10-slim

WORKDIR /app

RUN apt-get update && apt-get install -y \
    gcc \
    default-jdk \
    wget \
    && rm -rf /var/lib/apt/lists/*

RUN wget -q https://archive.apache.org/dist/hadoop/common/hadoop-3.2.1/hadoop-3.2.1.tar.gz && \
    tar -xzf hadoop-3.2.1.tar.gz -C /opt && \
    rm hadoop-3.2.1.tar.gz && \
    mv /opt/hadoop-3.2.1 /opt/hadoop

ENV HADOOP_HOME=/opt/hadoop
ENV JAVA_HOME=/usr/lib/jvm/default-java
ENV PATH=$PATH:$HADOOP_HOME/bin:$HADOOP_HOME/sbin
ENV LD_LIBRARY_PATH=$HADOOP_HOME/lib/native:$JAVA_HOME/lib/server:$LD_LIBRARY_PATH

RUN find $HADOOP_HOME/share/hadoop -name "*.jar" 2>/dev/null | tr '\n' ':' > /tmp/hadoop-classpath.txt

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY upload_to_hdfs.py .

RUN chmod +x upload_to_hdfs.py

ENTRYPOINT ["/bin/bash", "-c", "export CLASSPATH=$(cat /tmp/hadoop-classpath.txt) && exec python /app/upload_to_hdfs.py"]
