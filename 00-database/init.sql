CREATE TABLE IF NOT EXISTS project_tb (
    project_id VARCHAR(20) PRIMARY KEY,
    div_name VARCHAR(20),
    process VARCHAR(20),
    init_project BOOL,
    init_db BOOL,
    mqtt_server VARCHAR(20),
    kafka_server VARCHAR(20),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS record_tb (
    record_id SERIAL PRIMARY KEY,
    project_id VARCHAR(20),
    db_server VARCHAR(20),
    db_port VARCHAR(5),
    db_user VARCHAR(20),
    db_password VARCHAR(20),
    db_name VARCHAR(20),
    data_type VARCHAR(20),
    tb_name VARCHAR(20),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (project_id) REFERENCES project_tb(project_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS kafka_tb (
    kafka_id SERIAL PRIMARY KEY,
    project_id VARCHAR(20),
    data_type VARCHAR(20),
    kafka_topic VARCHAR(20),
    kafka_partition SMALLINT,
    previous_offset BIGINT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (project_id) REFERENCES project_tb(project_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS machine_tb (
    machine_id SERIAL PRIMARY KEY,
    project_id VARCHAR(20),
    mc_no VARCHAR(20),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (project_id) REFERENCES project_tb(project_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS col_name_tb (
    col_name_id SERIAL PRIMARY KEY,
    project_id VARCHAR(20),
    col_type VARCHAR(20),
    col_name VARCHAR(20),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (project_id) REFERENCES project_tb(project_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS external_tb (
    external_id SERIAL PRIMARY KEY,
    project_id VARCHAR(20),
    external_db VARCHAR(20),
    external_tb VARCHAR(20),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (project_id) REFERENCES project_tb(project_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS external_col_tb (
    external_col_id SERIAL PRIMARY KEY,
    project_id VARCHAR(20),
    external_col VARCHAR(20),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (project_id) REFERENCES project_tb(project_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS calculate_tb (
    calculate_id SERIAL PRIMARY KEY,
    project_id VARCHAR(20),
    data_type VARCHAR(20),
    calculate_no VARCHAR(20),
    calculate_factor VARCHAR(20),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (project_id) REFERENCES project_tb(project_id) ON DELETE CASCADE
);


CREATE TABLE IF NOT EXISTS schedule_tb (
    schedule_id SERIAL PRIMARY KEY,
    project_id VARCHAR(20),
    data_type VARCHAR(20),
    schedule VARCHAR(20),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (project_id) REFERENCES project_tb(project_id) ON DELETE CASCADE
);
-- demo insert
-- INSERT project
-- INSERT INTO public.project_tb
-- (project_id, div_name, process, init_project, init_db)
-- VALUES
--   ('mic1', 'mic', 'demo1', True, True);

-- -- INSERT record_tb
-- INSERT INTO public.record_tb
-- (project_id, db_name, data_type, tb_name)
-- VALUES
--   ('mic1', 'iiot_db', 'data', 'production_demo1'),
--   ('mic1', 'iiot_db', 'status', 'status_demo1'),
--   ('mic1', 'iiot_db', 'alarm', 'alarm_demo1');

-- -- INSERT kafka_tb
-- INSERT INTO public.kafka_tb
-- (project_id, data_type, kafka_topic, kafka_partition, previous_offset)
-- VALUES
--   ('mic1', 'data', 'k_datamicdemo1', 0, 0),
--   ('mic1', 'data', 'k_mqttmicdemo1', 0, 0),
--   ('mic1', 'status', 'k_statusmicdemo1', 0, 0),
--   ('mic1', 'status', 'k_mqttmicdemo1', 0, 0),
--   ('mic1', 'alarm', 'k_alarmmicdemo1', 0, 0),
--   ('mic1', 'alarm', 'k_mqttmicdemo1', 0, 0);

-- -- INSERT machine_tb
-- INSERT INTO public.machine_tb
-- (project_id, mc_no)
-- VALUES
--   ('mic1', 'a1'),
--   ('mic1', 'a2'),
--   ('mic1', 'a3'),
--   ('mic1', 'a4');

-- -- INSERT col_name_tb
-- INSERT INTO public.col_name_tb
-- (project_id, col_type, col_name)
-- VALUES
--   ('mic1', 'col_string_dfl','mc_no'),
--   ('mic1', 'col_string_dfl','process'),
--   ('mic1', 'col_string_dfl','mac_id'),
--   ('mic1', 'col_string','lot'),
--   ('mic1', 'col_string','model'),
--   ('mic1', 'col_float_dfl','broker'),
--   ('mic1', 'col_float_dfl','modbus'),
--   ('mic1', 'col_float_dfl','device_status'),
--   ('mic1', 'col_float','data1'),
--   ('mic1', 'col_float','data2'),
--   ('mic1', 'col_float','data3'),
--   ('mic1', 'col_float','data4'),
--   ('mic1', 'col_float','data5'),
--   ('mic1', 'col_float','data6'),
--   ('mic1', 'col_float','data7'),
--   ('mic1', 'col_float','data8'),
--   ('mic1', 'col_float','data9'),
--   ('mic1', 'col_float','data10');


-- -- INSERT calculate_tb
-- INSERT INTO public.calculate_tb
-- (project_id, data_type, calculate_no,calculate_factor)
-- VALUES
--   ('mic1', 'data','1','lot'),
--   ('mic1', 'data','1','model');


-- SQL
-- CREATE TABLE   IF NOT EXISTS production_demo1 (
-- 	  registered DATETIME  DEFAULT CURRENT_TIMESTAMP,
--     timestamp DATETIME,
--     mc_no VARCHAR(20),
--     process VARCHAR(20),
--     mac_id VARCHAR(20),
--     lot VARCHAR(20),
--     model VARCHAR(20),
--     broker FLOAT,
--     modbus FLOAT,
--     device_status FLOAT,
--     data1 FLOAT,
--     data2 FLOAT,
--     data3 FLOAT,
--     data4 FLOAT,
--     data5 FLOAT,
--     data6 FLOAT,
--     data7 FLOAT,
--     data8 FLOAT,
--     data9 FLOAT,
--     data10 FLOAT
-- );


-- CREATE TABLE  IF NOT EXISTS status_demo1 (
-- 	registered DATETIME  DEFAULT CURRENT_TIMESTAMP,
--     timestamp DATETIME,
--     mc_no VARCHAR(20),
--     process VARCHAR(20),
--     mac_id VARCHAR(20),
--     broker FLOAT,
--     modbus FLOAT,
--     device_status FLOAT,
-- 	  status VARCHAR(20)
-- );


-- CREATE TABLE IF NOT EXISTS alarm_demo1 (
-- 	registered DATETIME  DEFAULT CURRENT_TIMESTAMP,
--     timestamp DATETIME,
--     mc_no VARCHAR(20),
--     process VARCHAR(20),
--     mac_id VARCHAR(20),
--     broker FLOAT,
--     modbus FLOAT,
--     device_status FLOAT,
-- 	   status VARCHAR(20)
-- );
