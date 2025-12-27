
## Connection port
HTTP : 8123 , TCP : 9000

## docker command
docker compose up -d

## create cluster database
CREATE DATABASE IF NOT EXISTS iot_db ON CLUSTER replicated_cluster;

## production data
### kafka engine 
CREATE TABLE  iot_db.datamicdemo1_raw ON CLUSTER replicated_cluster (\
    topic String,\
    lot String,\
    data1 UInt32,\
    data2 UInt32,\
    data3 UInt32,\
    data4 UInt32,\
    data5 UInt32,\
    data6 UInt32,\
    data7 UInt32,\
    data8 UInt32,\
    data9 UInt32,\
    data10 UInt32\
)\
ENGINE = Kafka\
SETTINGS\
    kafka_broker_list = 'localhost:29092,localhost:39092,localhost:49092',\
    kafka_topic_list = 'k_datamicdemo1',\
    kafka_group_name = 'ck_group1',\
    kafka_format = 'JSONEachRow',\
    kafka_num_consumers = 1;

### consume kafka data 
CREATE TABLE  iot_db.datamicdemo1 ON CLUSTER replicated_cluster(\
    event_time DateTime('Asia/Bangkok') DEFAULT now(),\
    topic String,\
    lot String,\
    data1 UInt32,\
    data2 UInt32,\
    data3 UInt32,\
    data4 UInt32,\
    data5 UInt32,\
    data6 UInt32,\
    data7 UInt32,\
    data8 UInt32,\
    data9 UInt32,\
    data10 UInt32\
)\
ENGINE = ReplicatedMergeTree(
    '/clickhouse/tables/{shard}/iot_db/datamicdemo1','{replica}')\
ORDER BY event_time;

### Materialized View
CREATE MATERIALIZED VIEW iot_db.mv_datamicdemo1 ON CLUSTER replicated_cluster\
TO iot_db.datamicdemo1 AS\
SELECT * FROM iot_db.datamicdemo1_raw;

### show data
SELECT * FROM iot_db.datamicdemo1;

### show table
SELECT *\
FROM cluster('replicated_cluster', system.tables)\
WHERE database = 'iot_db';


## status data
### kafka engine 
CREATE TABLE  iot_db.statusmicdemo1_raw ON CLUSTER replicated_cluster (\
    topic String,\
    status String )\
ENGINE = Kafka\
SETTINGS\
    kafka_broker_list = 'localhost:29092,localhost:39092,localhost:49092',\
    kafka_topic_list = 'k_statusmicdemo1',\
    kafka_group_name = 'ck_group2',\
    kafka_format = 'JSONEachRow',\
    kafka_num_consumers = 1;

### consume kafka data 
CREATE TABLE  iot_db.statusmicdemo1 ON CLUSTER replicated_cluster(\
    event_time DateTime('Asia/Bangkok') DEFAULT now(),\
    topic String,\
    status String)\
ENGINE = ReplicatedMergeTree(
    '/clickhouse/tables/{shard}/iot_db/statusmicdemo1','{replica}')\
ORDER BY event_time;

### Materialized View
CREATE MATERIALIZED VIEW iot_db.mv_statusmicdemo1 ON CLUSTER replicated_cluster\
TO iot_db.statusmicdemo1 AS\
SELECT * FROM iot_db.statusmicdemo1_raw;

### show data
SELECT * FROM iot_db.statusmicdemo1;

### show table
SELECT *\
FROM cluster('replicated_cluster', system.tables)\
WHERE database = 'iot_db';


## alarm data
### kafka engine 
CREATE TABLE  iot_db.alarmmicdemo1_raw ON CLUSTER replicated_cluster (\
    topic String,\
    status String )\
ENGINE = Kafka\
SETTINGS\
    kafka_broker_list = 'localhost:29092,localhost:39092,localhost:49092',\
    kafka_topic_list = 'k_alarmmicdemo1',\
    kafka_group_name = 'ck_group3',\
    kafka_format = 'JSONEachRow',\
    kafka_num_consumers = 1;

### consume kafka data 
CREATE TABLE  iot_db.alarmmicdemo1 ON CLUSTER replicated_cluster(\
    event_time DateTime('Asia/Bangkok') DEFAULT now(),\
    topic String,\
    status String)\
ENGINE = ReplicatedMergeTree(
    '/clickhouse/tables/{shard}/iot_db/alarmmicdemo1','{replica}')\
ORDER BY event_time;

### Materialized View
CREATE MATERIALIZED VIEW iot_db.mv_alarmmicdemo1 ON CLUSTER replicated_cluster\
TO iot_db.alarmmicdemo1 AS\
SELECT * FROM iot_db.alarmmicdemo1_raw;

### show data
SELECT * FROM iot_db.alarmmicdemo1;

### show table
SELECT *\
FROM cluster('replicated_cluster', system.tables)\
WHERE database = 'iot_db';

## device data
### kafka engine 
CREATE TABLE  iot_db.mqttmicdemo1_raw ON CLUSTER replicated_cluster (\
    topic String,\
    broker UInt8,\
    modbus UInt8,\
    mac_id String)\
ENGINE = Kafka\
SETTINGS\
    kafka_broker_list = 'localhost:29092,localhost:39092,localhost:49092',\
    kafka_topic_list = 'k_mqttmicdemo1',\
    kafka_group_name = 'ck_group4',\
    kafka_format = 'JSONEachRow',\
    kafka_num_consumers = 1;

### consume kafka data 
CREATE TABLE  iot_db.mqttmicdemo1 ON CLUSTER replicated_cluster(\
    event_time DateTime('Asia/Bangkok') DEFAULT now(),\
    topic String,\
    broker UInt8,\
    modbus UInt8,\
    mac_id String)\
ENGINE = ReplicatedMergeTree(
    '/clickhouse/tables/{shard}/iot_db/mqttmicdemo1','{replica}')\
ORDER BY event_time;

### Materialized View
CREATE MATERIALIZED VIEW iot_db.mv_mqttmicdemo1 ON CLUSTER replicated_cluster\
TO iot_db.mqttmicdemo1 AS\
SELECT * FROM iot_db.mqttmicdemo1_raw;

### show data
SELECT * FROM iot_db.mqttmicdemo1;

### show table
SELECT *\
FROM cluster('replicated_cluster', system.tables)\
WHERE database = 'iot_db';