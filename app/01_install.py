import streamlit as st
import dotenv
import os 
import warnings
import time
import pandas as pd
import paho.mqtt.client as mqtt
from confluent_kafka import Consumer
import psycopg2
import csv
import io
from sqlalchemy import text

def welcome():
    with st.form("step1_form", clear_on_submit=False):
        st.subheader("Step 1: Welcome")
        st.write("Welcome to the installation Machine Monitoring System [MMS]. Click Next to continue.")

        col1, col2 = st.columns(2)
        with col1:
            if st.form_submit_button("Next ➡️"):
                st.session_state.step = 2
                st.rerun()

def add_project():
    error_message = None
    if 'div_name' not in st.session_state:
        st.session_state.div_name = ''
    if 'process' not in st.session_state:
        st.session_state.process = ''
    if 'project_id' not in st.session_state:
        st.session_state.project_id = ''

    with st.form("step2_form", clear_on_submit=False):
        st.subheader("Step 2: Project name")
        col1, col2 = st.columns(2)
        with col1:
            div_name_input = st.text_input("Division name", value=st.session_state.div_name).lower()
            process_name_input = st.text_input("Process name", value=st.session_state.process).lower()

        col1, col2, col3 = st.columns([1, 5, 1])
        with col1:
            back = st.form_submit_button("⬅️ Back",use_container_width=True)
            if back:
                st.session_state.step = 1
                st.rerun()

        with col3:
            next_btn = st.form_submit_button("Next ➡️",use_container_width=True)
            if next_btn:
                if div_name_input and process_name_input:
                    error_message,project_id = generate_project_id(div_name_input,process_name_input)
                    if project_id !="":
                        st.session_state.div_name = div_name_input
                        st.session_state.process = process_name_input
                        st.session_state.project_id = project_id
                        st.session_state.step = 3
                        st.rerun()
                else:
                    error_message = 'Please fill Division or Process'

        if error_message:
            st.error(error_message, icon="❌")
            time.sleep(1)
            st.rerun()

def generate_project_id(div,process):
    # check project duplicate
    query_1 = f"select project_id from project_tb where div_name='{div}' and process='{process}' order by created_at desc"
    df_duplicate = conn.query(query_1,ttl=60)

    if df_duplicate.empty: # can do
        # generate
        query_2 = f"select project_id from project_tb where div_name='{div}' order by created_at desc"
        df = conn.query(query_2,ttl=60)
        if df.empty:
            project_id = f"{div}1"
            msg = ''
        else:
            last_project_id = df.iloc[0].values[0]
            project_id = int(last_project_id[3:5])+1
            project_id = f"{div}{project_id}"
            msg = ''
    else: # can't do
        project_id = ''
        msg = 'Project already created'

    return msg,project_id

def add_datasource():
    error_message = None
    if 'mqtt_server' not in st.session_state:
        st.session_state.mqtt_server = ''
    if 'kafka_server' not in st.session_state:
        st.session_state.kafka_server = ''
    if 'kafka_partition' not in st.session_state:
        st.session_state.kafka_partition = 0
    if 'db_server' not in st.session_state:
        st.session_state.db_server = ''
    if 'db_port' not in st.session_state:
        st.session_state.db_port = ''
    if 'db_user' not in st.session_state:
        st.session_state.db_user = ''
    if 'db_password' not in st.session_state:
        st.session_state.db_password = ''

    with st.form("step3_form", clear_on_submit=False):
        st.subheader("Step 3: Data source")
        col1, col2  = st.columns(2)
        with col1:
            mqtt_server_input = st.text_input("MQTT Server",value=st.session_state.mqtt_server)
            mqtt_check = st.form_submit_button("✅ Test MQTT Connection", type="secondary")
            if mqtt_check:
                conn_mqtt(mqtt_server_input)

            kafka_server_input = st.text_input("KAFKA Server",value=st.session_state.kafka_server)
            kafka_partition = st.number_input("kafka partition",min_value=0,max_value=9,step=1,value=st.session_state.kafka_partition)
            
            kafka_check = st.form_submit_button("✅Test KAFKA Connectionn", type="secondary")
            
            if kafka_check:
                conn_kafka(kafka_server_input)
                check_kafka_partition_free = check_partition(kafka_partition)
                if check_kafka_partition_free == 0:
                    st.error("Kafka partition already used", icon="❌")
                    time.sleep(1)
                    st.rerun()
                    
            # db_server_input = st.text_input("Database Server",value=st.session_state.db_server)
            # db_port_input = st.text_input("Database Port",value=st.session_state.db_port,placeholder='')
            # db_user_input = st.text_input("Database Username",value=st.session_state.db_user,placeholder='')
            # df_password_input = st.text_input("Database Password",value=st.session_state.db_password,type="password",placeholder='')
            # db_check = st.form_submit_button("✅Test Database Connectionn", type="secondary")
            # if db_check:
            #     conn_postgres(db_server_input,db_port_input,db_user_input,df_password_input)

        col1, col2, col3 = st.columns([1, 5, 1])
        with col1:
            back = st.form_submit_button("⬅️ Back",use_container_width=True)
            if back:
                st.session_state.step = 2
                st.rerun()
        with col3:
            next_btn = st.form_submit_button("Next ➡️",use_container_width=True)
            if next_btn:
                
                # if mqtt_server_input != "" and kafka_server_input != "" and check_kafka_partition_free == 1 and db_server_input !=""  and db_port_input !="" and db_user_input !="" and df_password_input !="":
                if mqtt_server_input != "" and kafka_server_input != "":
                    st.session_state.mqtt_server = mqtt_server_input
                    st.session_state.kafka_server = kafka_server_input
                    # st.session_state.db_server = db_server_input
                    # st.session_state.db_port = db_port_input
                    # st.session_state.db_user = db_user_input
                    # st.session_state.db_password = df_password_input
                    st.session_state.step = 4
                    st.rerun()
                else:
                    error_message = 'Please fill Mqtt server or Kafka serve or Database name or Kafka partition duplicate'
    if error_message:
        st.error(error_message, icon="❌")
        time.sleep(1)
        st.rerun()

def conn_mqtt(ip):
    client = mqtt.Client()
    try:
        client.connect(ip, 1883, 3)
        client.disconnect()
        st.success("Successfully connected MQTT Broker")

    except Exception as e:
        st.error(f"Cannot connected MQTT broker:{e}", icon="❌")

def conn_kafka(ip):
    server = f"{ip}:29092,{ip}:39092,{ip}:49092"
    conf_consumer = {
        'bootstrap.servers': server,
        'group.id': 'streamlit',
        'auto.offset.reset': 'latest'
    }
    consumer = Consumer(conf_consumer)
    try:
        metadata = consumer.list_topics(timeout=3)
        if len(metadata.brokers.items()) == 3:
            st.success("Successfully connected KAFKA Broker")
    except Exception as e:
        st.error("Cannot connected KAFKA broker", icon="❌")

def check_partition(partition):
    query = f"select kafka_partition from kafka_tb"
    try:
        df = conn.query(query,ttl=60)
        if df.empty:
            return 1
        else:
            df = df.drop_duplicates()
            partition_list = df['kafka_partition'].tolist()
            if partition in partition_list:
                return 0
            else:
                return 1
    except:
        return 0

def conn_postgres(ip,port,user,pwd):
    try:
        conn = psycopg2.connect(
            host=ip,
            database='postgres',
            user=user,
            password=pwd,
            port=int(port),
            connect_timeout=5
        )
        st.success("Successfully connected Database")
    except Exception as e:
        st.error("Cannot connected Database", icon="❌")

def insert_postgres(query):
    conn = None
    try:
        conn = st.connection("postgres", type="sql")
        with conn.session as session:
            session.execute(text(query))
            session.commit()
        return 1

    except Exception as e:
        st.error(f"Insert failed: {e}", icon="❌")
        return 0

def add_machine():
    error_message = None  
    machines_str = ""
    if "mc_no_list" not in st.session_state:
        st.session_state.mc_no_list = []

    with st.form("step4_form", clear_on_submit=False):
        st.subheader("Step 4: Machine")
        col1, col2 = st.columns(2)
        with col1:
            machine_input = st.text_input("Machine no.",value="",).lower()
            uploaded_file = st.file_uploader("🔗 Choose a CSV file", type="csv")
            add_mc_btn = st.form_submit_button("✅Add machine", type="secondary")
            if uploaded_file is not None:
                time.sleep(0.5)
                df = pd.read_csv(uploaded_file)
                if "mc" in df.columns:
                    st.session_state.mc_no_list = df["mc"].dropna().astype(str).tolist()

            option_mc_del = st.multiselect('Delete Machine',st.session_state.mc_no_list,placeholder="select Machine")
            del_mc_btn = st.form_submit_button("⛔Delete machine", type="secondary")

            if machine_input and add_mc_btn:
                if machine_input not in st.session_state.mc_no_list:
                    st.session_state.mc_no_list.append(machine_input)
                else:
                    error_message = f"Machine '{machine_input}' already added"
                st.rerun()
            if del_mc_btn and option_mc_del:
                for mc in option_mc_del:
                    if mc in st.session_state.mc_no_list:
                        st.session_state.mc_no_list.remove(mc)
                st.rerun()      
        with col2:
            if st.session_state.mc_no_list:
                st.text("Machines No.")
                machines_str = ",".join(st.session_state.mc_no_list)
                st.text(machines_str)

        col1, col2, col3 = st.columns([1, 5, 1])
        with col1:
            back = st.form_submit_button("⬅️ Back",use_container_width=True)
            if back:
                st.session_state.step = 3
                st.rerun()
        with col3:
            next_btn = st.form_submit_button("Next ➡️",use_container_width=True)
            if next_btn:
                if machines_str !="":
                    st.session_state.step = 5
                    st.rerun() 
                else:
                    error_message = "Please input machine name"
        if error_message:
            st.error(error_message, icon="❌")
            st.rerun() 

def add_params():
    error_message = None
    if "params_list" not in st.session_state:
        st.session_state.params_list = []
    with st.form("step5_form", clear_on_submit=False):
        st.subheader("Step 5: Parameter")

        col1, col2 = st.columns(2)
        with col1:
            col1_value = st.text_input("Params name", key="col1_input")
        with col2:
            col2_options = ["col_string", "col_float"]
            col2_value = st.selectbox("Select Data type", col2_options, key="col2_select")

        add_param_btn = st.form_submit_button("✅Add parameter", type="secondary")
        if add_param_btn:
            if col1_value:
                st.session_state.params_list.append({"Params": col1_value, "DataType": col2_value})
        # delete
        delete_checkboxes = []
        if st.session_state.params_list:
            st.write("**Parameters added:**")
            df = pd.DataFrame(st.session_state.params_list)

            for i, row in df.iterrows():
                col1, col2, col3 = st.columns([3, 3, 1]) 
                with col1:
                    st.write(row["Params"])
                with col2:
                    st.write(row["DataType"])
                with col3:
                    delete_checkbox = st.checkbox("Delete", key=f"delete_{i}", label_visibility="collapsed")
                    delete_checkboxes.append(delete_checkbox)

            submit_delete = st.form_submit_button("⛔Delete selected", type="secondary")
            if submit_delete:
                st.session_state.params_list = [
                    row for i, row in enumerate(st.session_state.params_list) if not delete_checkboxes[i]
                ]
                st.success("Selected rows deleted successfully.")
                st.rerun()

        col1, col2, col3 = st.columns([1, 5, 1])
        with col1:
            back = st.form_submit_button("⬅️ Back",use_container_width=True)
            if back:
                st.session_state.step = 4
                st.rerun()

        with col3:
            next_btn = st.form_submit_button("Next ➡️",use_container_width=True)
            if next_btn:
                if st.session_state.params_list !=[]:
                    st.session_state.step = 6
                    st.rerun()
                else:
                    error_message = "Please input parameter"

        # Error message
        if error_message:
            st.error(error_message, icon="❌")
            time.sleep(1)
            st.rerun()

def add_method():
    error_message = None
    if 'calculate' not in st.session_state:
        st.session_state.calculate = ''
    if 'factor' not in st.session_state:
        st.session_state.factor = ''
    if 'dbext_name' not in st.session_state:
        st.session_state.dbext_name = ''
    if 'dbext_tb_name' not in st.session_state:
        st.session_state.dbext_tb_name = ''

    df = pd.DataFrame(st.session_state.params_list)

    with st.form("step6_form", clear_on_submit=False):
        st.subheader("Step 6: Calculation Method")
        col1, col2 = st.columns(2)
        with col1:
            if len(df[df["DataType"] == "col_string"]) > 0:
                calculate_select = st.selectbox('Select calculate method',('Group data by factor','All data record','Group data by factor && Combine with external data'),key='calculate_select')
                calculate_dict = {
                    "Group data by factor":1,
                    "All data record":2,
                    "Group data by factor && Combine with external data":3
                }
                calculate_select_value = calculate_dict.get(calculate_select)
                
                
                if calculate_select_value == 1 or calculate_select_value == 3:
                    if len(df[df["DataType"] == "col_string"]) > 0:
                        df = df[df["DataType"] == "col_string"]
                        factor = df["Params"].tolist()
                        calculate_factor = st.multiselect('Select factor fot separate group data (max 5)',factor,key='keyword_separate_group_data',max_selections = 5)
                        st.session_state.factor = calculate_factor

                st.session_state.calculate = calculate_select_value
            
            else:
                calculate_select = st.selectbox('Select calculate method',('Group data by factor','All data record'),key='calculate_select')
                calculate_dict = {
                    "Group data by factor":1,
                    "All data record":2
                }
                calculate_select_value = calculate_dict.get(calculate_select)
                
                if calculate_select_value == 1 or calculate_select_value == 3:
                    if len(df[df["DataType"] == "col_string"]) > 0:
                        df = df[df["DataType"] == "col_string"]
                        factor = df["Params"].tolist()
                        calculate_factor = st.multiselect('Select factor fot separate group data (max 5)',factor,key='keyword_separate_group_data',max_selections = 5)
                        st.session_state.factor = calculate_factor
                st.session_state.calculate = calculate_select_value      

        col1, col2, col3 = st.columns([1, 5, 1])
        with col1:
            back = st.form_submit_button("⬅️ Back",use_container_width=True)
            if back:
                st.session_state.step = 5
                st.rerun()

        with col3:
            next_btn = st.form_submit_button("Next ➡️",use_container_width=True)
            if next_btn:
                if st.session_state.calculate == 3:
                    st.session_state.step = 7
                else:
                    st.session_state.step = 8
                st.rerun()

        if error_message:
            st.error(error_message, icon="❌")
            time.sleep(1)
            st.rerun()

def add_external():
    error_message = None
    if 'dbext_name' not in st.session_state:
        st.session_state.dbext_name = ''
    if 'dbext_tb_name' not in st.session_state:
        st.session_state.dbext_tb_name = ''
    if 'dbext_col_name_list' not in st.session_state:
        st.session_state.dbext_col_name_list = ''

    with st.form("step7_form", clear_on_submit=False):
        st.subheader("Step 7: Add external database")
        col1, col2 = st.columns(2)
        with col1:
            dbext_db_input = st.text_input("Database Name",value=st.session_state.dbext_name,placeholder='your database')  
            dbext_tb_input = st.text_input("Table Name",value=st.session_state.dbext_tb_name,placeholder='your table')

            df = pd.DataFrame(st.session_state.params_list) 
            if len(df[df["DataType"] == "col_string"]) > 0:
                df = df[df["DataType"] == "col_string"]
                factor = df["Params"].tolist()
                dbext_col_input = st.multiselect('Select factor fot separate group data (max 5)',factor,key='keyword_separate_group_data',max_selections = 5)
            st.session_state.dbext_col_name_list = dbext_col_input

        with col2:
            if st.session_state.dbext_col_name_list:
                st.text("External column name")
                ext_col_str = ",".join(st.session_state.dbext_col_name_list)
                st.text(ext_col_str)

        col1, col2, col3 = st.columns([1, 5, 1])
        with col1:
            back = st.form_submit_button("⬅️ Back",use_container_width=True)
            if back:
                st.session_state.step = 6
                st.rerun()
        with col3:
            next_btn = st.form_submit_button("Next ➡️",use_container_width=True)
            if next_btn:
                st.session_state.dbext_name = dbext_db_input
                st.session_state.dbext_tb_name = dbext_tb_input
                st.session_state.step = 8
                st.rerun()

        if error_message:
            st.error(error_message, icon="❌")
            time.sleep(1)
            st.rerun()

def add_schedule():
    error_message = ''
    if 'schedule_data' not in st.session_state:
        st.session_state.schedule_data = ''
    if 'schedule_status' not in st.session_state:
        st.session_state.schedule_status = ''
    if 'schedule_alarm' not in st.session_state:
        st.session_state.schedule_alarm = ''

    with st.form("step6_form", clear_on_submit=False):
        st.subheader("Step 8: Schedule")
        col1, col2 = st.columns(2)
        with col1:
            schedule_data = st.selectbox('Select Data Schedule',('every 1 minute','every 5 minute','every 10 minute','every 30 minute', 'every hourly'))
            schedule_status = st.selectbox('Select Status Schedule',('every 1 minute','every 5 minute','every 10 minute','every 30 minute', 'every hourly'))
            schedule_alarm = st.selectbox('Select Alarm Schedule',('every 1 minute','every 5 minute','every 10 minute','every 30 minute', 'every hourly'))

            st.session_state.schedule_data = schedule_data
            st.session_state.schedule_status = schedule_status
            st.session_state.schedule_alarm = schedule_alarm

        col1, col2, col3 = st.columns([1, 5, 1])
        with col1:
            back = st.form_submit_button("⬅️ Back",use_container_width=True)
            if back:
                st.session_state.step = 6
                st.rerun()

        with col3:
            next_btn = st.form_submit_button("Finish 🎉",use_container_width=True)
            if next_btn:
                error_message = final_config()
        if error_message == (None, None, None, None, None, None,None, None):
            progress_text = "Operation in progress. Please wait."
            my_bar = st.progress(0, text=progress_text)
            for percent_complete in range(100):
                time.sleep(0.05)
                my_bar.progress(percent_complete + 1, text=progress_text)
            time.sleep(1)
            my_bar.empty()

            st.success("Project install successfully") 
            time.sleep(1)
            st.session_state.step = 1
            st.session_state.clear()
            st.rerun()
        elif error_message:
            st.error(f"Project install failed: {error_message}", icon="❌")
            time.sleep(1)
            st.session_state.step = 1
            st.session_state.clear()
            st.rerun()

def project_tb():
    try:
        project_id = st.session_state.project_id
        div_name = st.session_state.div_name
        process_name =  st.session_state.process
        mqtt_server = st.session_state.mqtt_server
        kafka_server = st.session_state.kafka_server

        query = f"INSERT INTO project_tb (project_id, div_name, process, init_project, init_db,mqtt_server,kafka_server, created_at)\
            VALUES('{project_id}','{div_name}','{process_name}', True, True,'{mqtt_server}','{kafka_server}', CURRENT_TIMESTAMP);"
        insert_postgres(query)
    except Exception as e:
        error_message = e
        return error_message

def machine_tb():
    try:
        project_id = st.session_state.project_id
        mc_list = st.session_state.mc_no_list
        for mc in mc_list:
            query = f"INSERT INTO machine_tb (machine_id, project_id, mc_no, created_at) \
                VALUES(nextval('machine_tb_machine_id_seq'::regclass), '{project_id}','{mc}', CURRENT_TIMESTAMP);"
            insert_postgres(query)  
    except Exception as e:
        error_message = e
        return error_message

def col_name_tb():
    try:
        project_id = st.session_state.project_id
        params_list = st.session_state.params_list
        df_params_list = pd.DataFrame(params_list)
        param_dfl = {
            "Params":["mc_no","process","mac_id","broker","modbus","device_status","rssi"],
            "DataType":["col_string_dfl","col_string_dfl","col_string_dfl","col_float_dfl","col_float_dfl","col_float_dfl","col_float_dfl"]
        }
        df_params_dfl = pd.DataFrame(param_dfl)
        df_params = pd.concat([df_params_dfl,df_params_list])

        for index, row in df_params.iterrows():
            query = f"INSERT INTO col_name_tb (col_name_id, project_id, col_type, col_name, created_at) \
                VALUES(nextval('col_name_tb_col_name_id_seq'::regclass), '{project_id}', '{row['DataType']}', '{row['Params']}', CURRENT_TIMESTAMP)"
            insert_postgres(query) 
    except Exception as e:
        error_message = e
        return error_message

def calculate_tb():
    try:
        project_id = st.session_state.project_id
        calculate_select_value = st.session_state.calculate
        calculate_factor = st.session_state.factor
        for factor in calculate_factor:
            query = f"INSERT INTO calculate_tb (calculate_id, project_id, data_type, calculate_no, calculate_factor, created_at) \
                VALUES(nextval('calculate_tb_calculate_id_seq'::regclass), '{project_id}', 'data', '{calculate_select_value}', '{factor}', CURRENT_TIMESTAMP)"
            insert_postgres(query)

    except Exception as e:
        error_message = e
        return error_message

def schedule_tb():
    try:
        project_id = st.session_state.project_id
        schedule_data = st.session_state.schedule_data
        schedule_status = st.session_state.schedule_status
        schedule_alarm = st.session_state.schedule_alarm

        query1 = f"INSERT INTO schedule_tb (schedule_id, project_id, data_type, schedule, created_at)\
                VALUES(nextval('schedule_tb_schedule_id_seq'::regclass), '{project_id}', 'data', '{schedule_data}', CURRENT_TIMESTAMP) "
        
        query2 = f"INSERT INTO schedule_tb (schedule_id, project_id, data_type, schedule, created_at)\
                VALUES(nextval('schedule_tb_schedule_id_seq'::regclass), '{project_id}', 'status', '{schedule_status}', CURRENT_TIMESTAMP) "
        
        query3 = f"INSERT INTO schedule_tb (schedule_id, project_id, data_type, schedule, created_at)\
                VALUES(nextval('schedule_tb_schedule_id_seq'::regclass), '{project_id}', 'alarm', '{schedule_alarm}', CURRENT_TIMESTAMP) "
        insert_postgres(query1) 
        insert_postgres(query2) 
        insert_postgres(query3)
    except Exception as e:
        error_message = e
        return error_message
    
def record_tb():
    try:
        project_id = st.session_state.project_id
        process_name = st.session_state.process
        div_name = st.session_state.div_name
        db_name = f"{div_name}-IIOT_db"
        db_server = st.session_state.db_server
        db_port = st.session_state.db_port
        db_user = st.session_state.db_user
        db_password = st.session_state.db_password

        data_type_list = ['data','status','alarm']
        for data_type in data_type_list:
            query = f"INSERT INTO record_tb (record_id, project_id, db_server, db_port, db_user, db_password, db_name, data_type, tb_name, created_at)\
                VALUES(nextval('record_tb_record_id_seq'::regclass), '{project_id}', '{db_server}', '{db_port}', '{db_user}', '{db_password}', '{db_name}',  '{data_type}', '{data_type}_{process_name}', CURRENT_TIMESTAMP)"
            insert_postgres(query)
    except Exception as e:
        error_message = e
        return error_message

def kafka_tb():
    try:
        project_id = st.session_state.project_id
        div_name = st.session_state.div_name
        process_name =  st.session_state.process

        kafka_type_list = ['data','data','status','status','alarm','alarm']
        kafka_partition = st.session_state.kafka_partition
        for kafka_type in kafka_type_list:
            query = f"INSERT INTO kafka_tb (kafka_id, project_id, data_type, kafka_topic, kafka_partition, previous_offset, created_at) \
                VALUES(nextval('kafka_tb_kafka_id_seq'::regclass), '{project_id}', '{kafka_type}', 'k_{kafka_type}{div_name}{process_name}', '{kafka_partition}', 0, CURRENT_TIMESTAMP)"
            insert_postgres(query)
    except Exception as e:
        error_message = e
        return error_message

def external_tb():
    try:
        project_id = st.session_state.project_id
        external_db = st.session_state.dbext_name
        external_tb = st.session_state.dbext_tb_name

        if external_db != None:
            query = f"INSERT INTO external_tb (external_id, project_id, external_db, external_tb, created_at) \
                VALUES(nextval('external_tb_external_id_seq'::regclass), '{project_id}','{external_db}','{external_tb}', CURRENT_TIMESTAMP)"
            insert_postgres(query)
    except Exception as e:
        error_message = e
        return error_message

def external_col_tb():
    try:
        project_id = st.session_state.project_id
        dbext_col_name_list = st.session_state.dbext_col_name_list
        for col in dbext_col_name_list:
            query = f"INSERT INTO external_col_tb (external_col_id, project_id, external_col, created_at) \
                VALUES(nextval('machine_tb_machine_id_seq'::regclass), '{project_id}','{col}', CURRENT_TIMESTAMP);"
            insert_postgres(query)  
    except Exception as e:
        error_message = e
        return error_message

def create_db_postgres():
    db_name = os.getenv("POSTGRES_DB")
    script_db = f"""CREATE SCHEMA IF NOT EXISTS {db_name};"""
    try:
        conn = psycopg2.connect(
            host=os.getenv("POSTGRES_HOST"),
            port=os.getenv("POSTGRES_PORT"),
            user=os.getenv("POSTGRES_USER"),
            password=os.getenv("POSTGRES_PASSWORD")
        )
        conn.autocommit = True
        cursor = conn.cursor()
        # create db
        cursor.execute(script_db)
    except Exception as e:
        print(f"error create database:{e}")
        error_message = f"error create database:{e}"
        return error_message
    finally:
        cursor.close()
        conn.close()

def create_table_postgres():
    db_name = os.getenv("POSTGRES_DB")
    process_name = st.session_state.process
    # insert column
    params_list = st.session_state.params_list
    df_params_list = pd.DataFrame(params_list)
    param_dfl = {
        "Params":["mc_no","process","mac_id","broker","modbus","device_status"],
        "DataType":["col_string_dfl","col_string_dfl","col_string_dfl","col_float_dfl","col_float_dfl","col_float_dfl"]
    }
    df_params_dfl = pd.DataFrame(param_dfl)
    df = pd.concat([df_params_dfl,df_params_list])

    # status
    script1 = f"""
    CREATE TABLE IF NOT EXISTS {db_name}.status_{process_name} (
        register_at TIMESTAMP  DEFAULT CURRENT_TIMESTAMP,
        timestamp_device TIMESTAMP,
        mc_no VARCHAR(20),
        process VARCHAR(20),
        mac_id VARCHAR(20),
        broker FLOAT,
        modbus FLOAT,
        device_status FLOAT,
        status VARCHAR(20));
        """
    # alarm
    script2 = f"""
    CREATE TABLE IF NOT EXISTS {db_name}.alarm_{process_name} (
        register_at TIMESTAMP  DEFAULT CURRENT_TIMESTAMP,
        timestamp_device TIMESTAMP,
        mc_no VARCHAR(20),
        process VARCHAR(20),
        mac_id VARCHAR(20),
        broker FLOAT,
        modbus FLOAT,
        device_status FLOAT,
        status VARCHAR(20));
        """
    # data
    mapping = {
    "col_string_dfl": "VARCHAR(20)",
    "col_string": "VARCHAR(20)",
    "col_float_dfl": "FLOAT",
    "col_float": "FLOAT"}
    df["SQL_Type"] = df["DataType"].map(mapping)

    sql_cols = ",\n  ".join([f"{row.Params} {row.SQL_Type}" for row in df.itertuples(index=False)])

    script3 = f"""
    CREATE TABLE IF NOT EXISTS {db_name}.data_{process_name} (
                register_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                timestamp_device TIMESTAMP,
                {sql_cols}
            );
            """
    scripts = f"{script1}{script2}{script3}"
    try:
        conn = psycopg2.connect(
            host=os.getenv("POSTGRES_HOST"),
            port=os.getenv("POSTGRES_PORT"),
            user=os.getenv("POSTGRES_USER"),
            password=os.getenv("POSTGRES_PASSWORD")
        )
        # conn.autocommit = True
        cursor = conn.cursor()
        cursor.execute(scripts)
        conn.commit()
        cursor.close()
        conn.close()
    except Exception as e:
        print(f"error create table:{e}")
        error_message = f"error create table:{e}"
        return error_message
    finally:
        cursor.close()
        conn.close()


def final_config():
    # try:
    # insert project_tb
    error_project_tb = project_tb()
    # insert mc no
    error_machine_tb = machine_tb()
    # insert column
    error_col_name_tb = col_name_tb()
    # insert calculate
    error_calculate_tb = calculate_tb()
    # insert schedule
    error_schedule_tb = schedule_tb()
    # insert kafka topic
    error_kafka_tb = kafka_tb()
    # create database
    error_create_db = create_db_postgres()
    # create table 
    error_create_tb = create_table_postgres()

    if st.session_state.factor == 3:
        # insert external_tb
        error_external_tb = external_tb()
        # insert external_col_tb
        error_external_col_tb = external_col_tb()
        return (error_project_tb,error_machine_tb,error_col_name_tb,error_calculate_tb,
                error_schedule_tb,error_kafka_tb,error_external_tb,error_external_col_tb,
                error_create_db,error_create_tb)
    else:
        return (error_project_tb,error_machine_tb,error_col_name_tb,error_calculate_tb,
                error_schedule_tb,error_kafka_tb,error_create_db,error_create_tb)
        
    # except Exception as e:
    #     print(f"cannot create project:{e}")
    #     error_message = f"cannot create project:{e}"
    #     return error_message

def main():
    if "step" not in st.session_state:
        st.session_state.step = 1
    st.subheader("✨ Installation Project")

    # STEP 1
    col1, col2, col3 = st.columns([1, 5, 1])
    with col2:
        if st.session_state.step == 1:
            welcome()
        # STEP 2
        elif st.session_state.step == 2:
            add_project()
        # STEP 3
        elif st.session_state.step == 3:
            add_datasource()
        # STEP 4
        elif st.session_state.step == 4:
            add_machine()
        # STEP 5
        elif st.session_state.step == 5:
            add_params()
        # STEP 6
        elif st.session_state.step == 6:
            add_method()
        # STEP 7
        elif st.session_state.step == 7:
            add_external()
        # STEP 8
        elif st.session_state.step == 8:
            add_schedule()

if __name__ == "__main__":
    warnings.filterwarnings('ignore')
    conn = st.connection(name="postgres",type="sql",ttl=600)
    dotenv_file = dotenv.find_dotenv()
    dotenv.load_dotenv(dotenv_file, override=True)
    main()
