CREATE DATABASE iot_db ON CLUSTER replicated_cluster;

-- CREATE TABLE iot_db.datamicdemo1_raw ON CLUSTER replicated_cluster (
-- ts DateTime,
-- topic String,
-- lot String,
-- data1 UInt32,
-- data2 UInt32,
-- data3 UInt32,
-- data4 UInt32,
-- data5 UInt32,
-- data6 UInt32,
-- data7 UInt32,
-- data8 UInt32,
-- data9 UInt32,
-- data10 UInt32
-- )
-- ENGINE = Kafka
-- SETTINGS
-- kafka_broker_list = '192.168.0.191:29092,192.168.0.191:39092,192.168.0.191:49092',
-- kafka_topic_list = 'k_datamicdemo1',
-- kafka_group_name = 'ck_group1',
-- kafka_format = 'JSONEachRow',
-- kafka_num_consumers = 1;

-- CREATE TABLE iot_db.datamicdemo1 ON CLUSTER replicated_cluster(
-- db_time DateTime('Asia/Bangkok') DEFAULT now(),
-- ts DateTime,
-- topic String,
-- lot String,
-- data1 UInt32,
-- data2 UInt32,
-- data3 UInt32,
-- data4 UInt32,
-- data5 UInt32,
-- data6 UInt32,
-- data7 UInt32,
-- data8 UInt32,
-- data9 UInt32,
-- data10 UInt32
-- )
-- ENGINE = ReplicatedMergeTree( '/clickhouse/tables/{shard}/iot_db/datamicdemo1','{replica}')
-- ORDER BY ts;

-- CREATE MATERIALIZED VIEW iot_db.mv_datamicdemo1 ON CLUSTER replicated_cluster
-- TO iot_db.datamicdemo1 AS
-- SELECT * FROM iot_db.datamicdemo1_raw;

-- CREATE TABLE iot_db.statusmicdemo1_raw ON CLUSTER replicated_cluster (
-- ts DateTime,
-- topic String,
-- status String )
-- ENGINE = Kafka
-- SETTINGS
-- kafka_broker_list = '192.168.0.191:29092,192.168.0.191:39092,192.168.0.191:49092',
-- kafka_topic_list = 'k_statusmicdemo1',
-- kafka_group_name = 'ck_group2',
-- kafka_format = 'JSONEachRow',
-- kafka_num_consumers = 1;

-- CREATE TABLE iot_db.statusmicdemo1 ON CLUSTER replicated_cluster(
-- db_time DateTime('Asia/Bangkok') DEFAULT now(),
-- ts DateTime,
-- topic String,
-- status String)
-- ENGINE = ReplicatedMergeTree( '/clickhouse/tables/{shard}/iot_db/statusmicdemo1','{replica}')
-- ORDER BY ts;

-- CREATE MATERIALIZED VIEW iot_db.mv_statusmicdemo1 ON CLUSTER replicated_cluster
-- TO iot_db.statusmicdemo1 AS
-- SELECT * FROM iot_db.statusmicdemo1_raw;

-- CREATE TABLE iot_db.alarmmicdemo1_raw ON CLUSTER replicated_cluster (
-- ts DateTime,
-- topic String,
-- status String )
-- ENGINE = Kafka
-- SETTINGS
-- kafka_broker_list = '192.168.0.191:29092,192.168.0.191:39092,192.168.0.191:49092',
-- kafka_topic_list = 'k_alarmmicdemo1',
-- kafka_group_name = 'ck_group3',
-- kafka_format = 'JSONEachRow',
-- kafka_num_consumers = 1;

-- CREATE TABLE iot_db.alarmmicdemo1 ON CLUSTER replicated_cluster(
-- db_time DateTime('Asia/Bangkok') DEFAULT now(),
-- ts DateTime,
-- topic String,
-- status String)
-- ENGINE = ReplicatedMergeTree( '/clickhouse/tables/{shard}/iot_db/alarmmicdemo1','{replica}')
-- ORDER BY ts;

-- CREATE MATERIALIZED VIEW iot_db.mv_alarmmicdemo1 ON CLUSTER replicated_cluster
-- TO iot_db.alarmmicdemo1 AS
-- SELECT * FROM iot_db.alarmmicdemo1_raw;

-- CREATE TABLE iot_db.mqttmicdemo1_raw ON CLUSTER replicated_cluster (
-- ts DateTime,
-- topic String,
-- broker UInt8,
-- modbus UInt8,
-- mac_id String)
-- ENGINE = Kafka
-- SETTINGS
-- kafka_broker_list = '192.168.0.191:29092,192.168.0.191:39092,192.168.0.191:49092',
-- kafka_topic_list = 'k_mqttmicdemo1',
-- kafka_group_name = 'ck_group4',
-- kafka_format = 'JSONEachRow',
-- kafka_num_consumers = 1;

-- CREATE TABLE iot_db.mqttmicdemo1 ON CLUSTER replicated_cluster(
-- db_time DateTime('Asia/Bangkok') DEFAULT now(),
-- ts DateTime,
-- topic String,
-- broker UInt8,
-- modbus UInt8,
-- mac_id String)
-- ENGINE = ReplicatedMergeTree( '/clickhouse/tables/{shard}/iot_db/mqttmicdemo1','{replica}')
-- ORDER BY ts;

-- CREATE MATERIALIZED VIEW iot_db.mv_mqttmicdemo1 ON CLUSTER replicated_cluster
-- TO iot_db.mqttmicdemo1 AS
-- SELECT * FROM iot_db.mqttmicdemo1_raw;