import streamlit as st
import os
from dotenv import load_dotenv,set_key
import dotenv
import subprocess
import pandas as pd
import psycopg2
import warnings
import time
from datetime import datetime
import paho.mqtt.client as mqtt
from confluent_kafka import Consumer
import pymssql
from pathlib import Path
from clickhouse_connect import get_client
import socket


warnings.filterwarnings('ignore')

def connect_postgres():
    try:
        return  psycopg2.connect(
                host=os.environ['POSTGRES_HOST'],
                database=os.environ['POSTGRES_DB'],
                user=os.environ['POSTGRES_USER'],
                password=os.environ['POSTGRES_PASSWORD'],
                port=int(os.environ['POSTGRES_PORT'])
            )
    except Exception as e:
        print(f"connect postgres error:{e}")

def connect_mssql(server,user,password,database,port):
    try:
        return  pymssql.connect(
                server=server,
                user=user,
                password=password,
                database=database,
                port=int(port)
            )
    except Exception as e:
        print(f"connect mssql error:{e}")

def execute_query(query,conn):
    try:
        df = pd.read_sql_query(query,conn)
        conn.close()
        return df
    except Exception as e:
        print(f"Error executing query:{e}")
    finally:
        conn.close()

def check_project(div,process):
    conn = connect_postgres()
    query = f"select * from project_tb where div_name='{div}' and process='{process}'"
    try:
        df = execute_query(query,conn)
        if df.empty:
            return 1
        else:
            return 2
    except:
        return 3

def check_partition(partition):
    conn = connect_postgres()
    query = f"select kafka_partition from kafka_tb"
    try:
        df = execute_query(query,conn)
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

def insert_postgres(query):
    try:
        conn = connect_postgres()
        cursor = conn.cursor()
        cursor.execute(query)
        conn.commit()
        cursor.close()
        conn.close()
    except Exception as e:
        print(f"error insert project to db:{e}")
        return 0
    finally:
        cursor.close()
        conn.close()

def create_project(div):
    try:
        # get last project id
        conn = connect_postgres()
        query = "select project_id from project_tb order by created_at desc"
        try:
            df = execute_query(query,conn)
            if df.empty:
                project_id = f"{div}1"
            else:
                last_project_id = df.iloc[0].values[0]
                project_id = int(last_project_id[3:5])+1
                project_id = f"{div}{project_id}"

            return project_id
        except Exception as e:
            print(f"error insert project to db:{e}")
            return 0
    except Exception as e:
        print(f"error insert project to db:{e}")
        return 0
    
# @st.fragment(run_every="10s")
def system_auto_refresh():
    broker_status = check_port('192.168.0.191',1883)
    kafka_status1 = check_port('192.168.0.191',29092)
    kafka_status2 = check_port('192.168.0.191',39092)
    kafka_status3 = check_port('192.168.0.191',49092)
    if kafka_status1 or kafka_status2 or kafka_status3:
        kafka_status = True
    db_status = check_port('192.168.0.191',9123)
    api_status = check_port('192.168.0.191',3000)
    col1, col2, col3, col4 = st.columns(4)
    with col1:
        colored_metric("MQTT Broker", "Connected" if broker_status else "Disconnected", broker_status, key="broker_metric")
    with col2:
        colored_metric("Kafka", "Connected" if kafka_status else "Disconnected", kafka_status, key="kafka_metric")
    with col3:
        colored_metric("Database", "Connected" if db_status else "Disconnected", db_status, key="db_metric")
    with col4:
        colored_metric("API", "Connected" if api_status else "Disconnected", api_status, key="api_metric")

# @st.fragment(run_every="10s")
def project_overview():
    # get total project
    conn = connect_postgres()
    query_project = f"SELECT project_id FROM project_tb"
    df_project = execute_query(query_project,conn)
    project_qty = len(df_project)

    # get total machine
    conn = connect_postgres()
    query_mc = f"SELECT mc_no FROM machine_tb"
    df_machine = execute_query(query_mc,conn)
    machine_qty = len(df_machine)

    # get System %EFF
    # broker_status = check_port('192.168.0.191',1883)
    # kafka_status1 = check_port('192.168.0.191',29092)
    # kafka_status2 = check_port('192.168.0.191',39092)
    # kafka_status3 = check_port('192.168.0.191',49092)
    # if kafka_status1 or kafka_status2 or kafka_status3:
    #     kafka_status = True
    # db_status = check_port('192.168.0.191',9123)
    
    # sys_eff = sum([broker_status,kafka_status,db_status])/3*100

    col1, col2, col3, col4 = st.columns(4)
    with col1:
        colored_metric2("Total Project", f"{project_qty} / 5", key="ttl_project")
    with col2:
        colored_metric2("Total Machine", f"{machine_qty} / 1000", key="ttl_machine")
    with col3:
        colored_metric2("System  %EFF", f"100 %", key="overall_sys")         
    with col4:
        colored_metric2("Network  %EFF", "100 %", key="overall_network")

def check_port(host, port, timeout=2):
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.settimeout(timeout)
        s.connect((host, port)) 
        s.close()  
        return True
    except (socket.timeout, ConnectionRefusedError, OSError):
        return False

def colored_metric(label, value, status, key):
    color = "#b6d7a8" if status == True else "#ea9999" 
    st.markdown(
        f"""
        <div style="
            background-color: {color};
            color: black;
            padding: 10px;
            border-radius: 15px;
            text-align: center;
            box-shadow: 2px 2px 8px rgba(0,0,0,0.2);
            margin: 10px;
        ">
            <h4 style="margin:0;">{label}</h4>
            <p style="font-size:24px; margin:0;">{value}</p>
        </div>
        """,
        unsafe_allow_html=True)

def colored_metric2(label, value, key):
    color = "#ffffff"
    st.markdown(
        f"""
        <div style="
            background-color: {color};
            color: black;
            padding: 10px;
            border-radius: 15px;
            text-align: center;
            box-shadow: 2px 2px 8px rgba(0,0,0,0.2);
            margin: 10px;
        ">
            <h4 style="margin:0;">{label}</h4>
            <p style="font-size:24px; margin:0;">{value}</p>
        </div>
        """,
        unsafe_allow_html=True)

def dashboard():
    st.subheader("Systems")
    system_auto_refresh()
    st.markdown("---")
    st.subheader("Project Overview")
    project_overview()
    ################################################################################


    #######################################################################################

    st.write("---")
    conn = connect_postgres()
    query_project_select = "SELECT project_id,process FROM project_tb "
    df_process = execute_query(query_project_select,conn)
    if len(df_process) > 0:
        col1,col2,col3 = st.columns(3)
        with col1:
            process_option = df_process['process'].tolist()
            process_select = st.selectbox("Please select project",process_option,key='process_select')

            project_id_select = df_process[df_process['process'] == process_select]
            project_id_select = project_id_select.iloc[0,0]

        # qty machine
        conn = connect_postgres()
        query_mc_select = f"SELECT mc_no FROM machine_tb WHERE project_id ='{project_id_select}'"
        df_machine_select = execute_query(query_mc_select,conn)
        machine_qty = len(df_machine_select)

        e,f,g,h= st.columns(4)
        e.metric("Process", process_select, border=True)
        f.metric("Total Machine", machine_qty, border=True)

        g.metric("Overall System  %EFF", "100 %", border=True)
        h.metric("Overall Network  %EFF", "100 %", border=True) 

def restart_container(container_name):
    try:
        result = subprocess.run(
            ["docker", "restart", container_name], 
            capture_output=True, 
            text=True,
        )
        if result.returncode == 0:
            st.success(f"Successfully restarted {container_name}!")
        else:
            st.error(f"Failed to restart {container_name}: {result.stderr}")

    except subprocess.CalledProcessError as e:
        st.error(f"Failed to restart Telegraf: {e.stderr}")

def project_wizzard():
    if "step" not in st.session_state:
        st.session_state.step = 1
    st.subheader("✨ Installation Project")

    # STEP 1
    col1, col2, col3 = st.columns([1, 5, 1])
    with col2:
        if st.session_state.step == 1:
            with st.form("step1_form", clear_on_submit=False):
                st.subheader("Step 1: Welcome")
                st.write("Welcome to the installation Machine Monitoring System [MMS]. Click Next to continue.")

                col1, col2 = st.columns(2)
                with col1:
                    if st.form_submit_button("Next ➡️"):
                        st.session_state.step = 2
                        st.rerun()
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
                    result = check_project(div_name_input, process_name_input)
                    if result == 1:  # can create
                        project_id = create_project(div_name_input)
                        
                        if project_id != 0:
                            st.session_state.project_id = project_id
                            st.session_state.div_name = div_name_input
                            st.session_state.process = process_name_input
                            st.session_state.step = 3
                            st.rerun()
                        else:
                            error_message = 'Project cannot be created'

                    elif result == 2:
                        error_message = 'Project already created'
                    elif result == 3:
                        error_message = 'Connection database error'
                    else:
                        error_message = 'Please contact MIC team'
                else:
                    error_message = 'Please fill Division or Process'

        if error_message:
            st.error(error_message, icon="❌")
            time.sleep(1)
            st.rerun()

def add_datasource():
    error_message = None
    if 'mqtt_server' not in st.session_state:
        st.session_state.mqtt_server = ''
    if 'kafka_server' not in st.session_state:
        st.session_state.kafka_server = ''
    if 'kafka_partition' not in st.session_state:
        st.session_state.kafka_partition = 0
    if 'db_type' not in st.session_state:
        st.session_state.db_type = None   
    if 'db_name' not in st.session_state:
        st.session_state.db_name = ''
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
        col1, col2 = st.columns(2)
        with col1:
            mqtt_server_input = st.text_input("MQTT Server",value=st.session_state.mqtt_server)
            mqtt_check = st.form_submit_button("✅ Test MQTT Connection", type="secondary")
            if mqtt_check:
                conn_mqtt(mqtt_server_input)

            kafka_server_input = st.text_input("KAFKA Server",value=st.session_state.kafka_server)
            kafka_check = st.form_submit_button("✅Test KAFKA Connectionn", type="secondary")
            if kafka_check:
                conn_kafka(kafka_server_input)

            kafka_partition = st.number_input("kafka partition",min_value=0,max_value=9,step=1,value=st.session_state.kafka_partition)
            ck_partition = check_partition(kafka_partition)
            options = ["Postgres SQL (free)", "Microsoft SQL server"]
            db_type_index = st.session_state.db_type if st.session_state.db_type is not None else 0
            db_type_input = st.radio("Database type",options,index=db_type_index)
            db_server_input = st.text_input("Database Server",value=st.session_state.db_server)
            db_port_input = st.text_input("Database Port",value=st.session_state.db_port,placeholder='5434')
            db_user_input = st.text_input("Database Username",value=st.session_state.db_user,placeholder='postgres')
            df_password_input = st.text_input("Database Password",value=st.session_state.db_password,type="password",placeholder='postgres')
            db_name_input = st.text_input("Database Name",value=st.session_state.db_name)

        col1, col2, col3 = st.columns([1, 5, 1])
        with col1:
            back = st.form_submit_button("⬅️ Back",use_container_width=True)
            if back:
                st.session_state.step = 2
                st.rerun()
        with col3:
            next_btn = st.form_submit_button("Next ➡️",use_container_width=True)
            if next_btn:
                if mqtt_server_input != "" and kafka_server_input != "" and db_name_input !="" and db_server_input !="" and ck_partition == 1:
                    st.session_state.mqtt_server = mqtt_server_input
                    st.session_state.kafka_server = kafka_server_input
                    st.session_state.kafka_partition = kafka_partition
                    st.session_state.db_server = db_server_input
                    st.session_state.db_name = db_name_input
                    st.session_state.db_port = db_port_input
                    st.session_state.db_user = db_user_input
                    st.session_state.db_password = df_password_input
                    st.session_state.db_type = options.index(db_type_input)
                    st.session_state.step = 4

                else:
                    error_message = 'Please fill Mqtt server or Kafka serve or Database name or Kafka partition duplicate'
    if error_message:
        st.error(error_message, icon="❌")
        time.sleep(1)
        st.rerun()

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
            add_mc_btn = st.form_submit_button("✅Add machine", type="secondary")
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
            time.sleep(1)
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


    with st.form("step6_form", clear_on_submit=False):
        st.subheader("Step 6: Calculation Method")
        col1, col2 = st.columns(2)
        with col1:
            calculate_select = st.selectbox('Select calculate method',('Group data by factor','All data record','Group data by factor && Combine with external data'),key='calculate_select')
            calculate_dict = {
                "Group data by factor":1,
                "All data record":2,
                "Group data by factor && Combine with external data":3
            }
            calculate_select_value = calculate_dict.get(calculate_select)
            
            df = pd.DataFrame(st.session_state.params_list) 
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
                else:st.session_state.step = 8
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

    with st.form("step7_form", clear_on_submit=False):
        st.subheader("Step 7: Add external database")
        col1, col2 = st.columns(2)
        with col1:
            dbext_db_input = st.text_input("Database Name",value=st.session_state.dbext_name,placeholder='your database')  
            dbext_tb_input = st.text_input("Table Name",value=st.session_state.dbext_tb_name,placeholder='your table')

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
    error_message = None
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

        if error_message == 0:
            st.success("Project install successfully") 
            time.sleep(1)
            st.session_state.step = 1
            st.session_state.clear()
            st.rerun()

        elif error_message !="" and error_message != None:
            st.error(error_message, icon="❌")
            time.sleep(1)
            st.rerun()

def final_config():
    try:
        ##############################################################################
        # insert project_tb
        project_id = st.session_state.project_id
        div_name = st.session_state.div_name
        process_name =  st.session_state.process
        mqtt_server = st.session_state.mqtt_server
        kafka_server = st.session_state.kafka_server
        query1 = f"INSERT INTO project_tb (project_id, div_name, process, init_project, init_db,mqtt_server,kafka_server, created_at)\
            VALUES('{project_id}','{div_name}','{process_name}', True, True,'{mqtt_server}','{kafka_server}', CURRENT_TIMESTAMP);"
        
        insert_postgres(query1)    
        ##############################################################################
        # insert mc no
        mc_list = st.session_state.mc_no_list
        for mc in mc_list:
            query2 = f"INSERT INTO machine_tb (machine_id, project_id, mc_no, created_at) \
                VALUES(nextval('machine_tb_machine_id_seq'::regclass), '{project_id}','{mc}', CURRENT_TIMESTAMP);"
            insert_postgres(query2)  
        ##############################################################################
        # insert column
        params_list = st.session_state.params_list
        df_params_list = pd.DataFrame(params_list)
        param_dfl = {
            "Params":["mc_no","process","mac_id","broker","modbus","device_status"],
            "DataType":["col_string_dfl","col_string_dfl","col_string_dfl","col_float_dfl","col_float_dfl","col_float_dfl"]
        }
        df_params_dfl = pd.DataFrame(param_dfl)
        df_params = pd.concat([df_params_dfl,df_params_list])

        for index, row in df_params.iterrows():
            query3 = f"INSERT INTO col_name_tb (col_name_id, project_id, col_type, col_name, created_at) \
                VALUES(nextval('col_name_tb_col_name_id_seq'::regclass), '{project_id}', '{row['DataType']}', '{row['Params']}', CURRENT_TIMESTAMP)"
            insert_postgres(query3) 
        ##############################################################################
        # insert calculate
        calculate_select_value = st.session_state.calculate
        calculate_factor = st.session_state.factor
        for factor in calculate_factor:
            query4 = f"INSERT INTO calculate_tb (calculate_id, project_id, data_type, calculate_no, calculate_factor, created_at) \
                VALUES(nextval('calculate_tb_calculate_id_seq'::regclass), '{project_id}', 'data', '{calculate_select_value}', '{factor}', CURRENT_TIMESTAMP)"
            insert_postgres(query4) 
        
        ##############################################################################
        # insert schedule
        schedule_data = st.session_state.schedule_data
        schedule_status = st.session_state.schedule_status
        schedule_alarm = st.session_state.schedule_alarm

        query5 = f"INSERT INTO schedule_tb (schedule_id, project_id, data_type, schedule, created_at)\
                VALUES(nextval('schedule_tb_schedule_id_seq'::regclass), '{project_id}', 'data', '{schedule_data}', CURRENT_TIMESTAMP) "
        
        query6 = f"INSERT INTO schedule_tb (schedule_id, project_id, data_type, schedule, created_at)\
                VALUES(nextval('schedule_tb_schedule_id_seq'::regclass), '{project_id}', 'status', '{schedule_status}', CURRENT_TIMESTAMP) "
        
        query7 = f"INSERT INTO schedule_tb (schedule_id, project_id, data_type, schedule, created_at)\
                VALUES(nextval('schedule_tb_schedule_id_seq'::regclass), '{project_id}', 'alarm', '{schedule_alarm}', CURRENT_TIMESTAMP) "
        insert_postgres(query5) 
        insert_postgres(query6) 
        insert_postgres(query7)

        ##############################################################################
        # insert db name
        db_name = st.session_state.db_name
        db_type_index =  st.session_state.db_type # 0:postgres,1:mssql
        db_server = st.session_state.db_server
        db_port = st.session_state.db_port
        db_user = st.session_state.db_user
        db_password = st.session_state.db_password

        data_type_list = ['data','status','alarm']
        for data_type in data_type_list:
            query8 = f"INSERT INTO record_tb (record_id, project_id, db_server, db_port, db_user, db_password, db_name, db_type, data_type, tb_name, created_at)\
                VALUES(nextval('record_tb_record_id_seq'::regclass), '{project_id}', '{db_server}', '{db_port}', '{db_user}', '{db_password}', '{db_name}', '{db_type_index}', '{data_type}', '{data_type}_{process_name}', CURRENT_TIMESTAMP)"
            insert_postgres(query8)
        ##############################################################################
        # insert kafka topic
        kafka_type_list = ['data','data','status','status','alarm','alarm']
        kafka_partition = st.session_state.kafka_partition
        for kafka_type in kafka_type_list:
            query9 = f"INSERT INTO kafka_tb (kafka_id, project_id, data_type, kafka_topic, kafka_partition, previous_offset, created_at) \
                VALUES(nextval('kafka_tb_kafka_id_seq'::regclass), '{project_id}', '{kafka_type}', 'k_{kafka_type}{div_name}{process_name}', '{kafka_partition}', 0, CURRENT_TIMESTAMP)"
            insert_postgres(query9)

        ##############################################################################
        # insert ext db
    
        external_db = st.session_state.dbext_name
        external_tb = st.session_state.dbext_tb_name
        if external_db != None:
            query10 = f"INSERT INTO external_tb (external_id, project_id, external_db, external_tb, created_at) \
                VALUES(nextval('external_tb_external_id_seq'::regclass), '{project_id}','{external_db}','{external_tb}', CURRENT_TIMESTAMP)"
            insert_postgres(query10)

        ##############################################################################
        # create database
        if db_type_index == 0: # postgres
            create_db_postgres(db_name)
            # create table
            err_create_tb = create_table_postgres(df_params,process_name,db_name)
            error_message = err_create_tb
        elif db_type_index == 1: # mssql
            create_db_mssql(db_server,db_user,db_password,db_name,db_port)
            # create table
            err_create_tb = create_table_mssql(df_params,process_name,db_server,db_user,db_password,db_name,db_port)
            error_message = err_create_tb

        ###############################################################################
        # create DAG
        create_dag(project_id,schedule_data,schedule_status,schedule_alarm)

        ###############################################################################
        # create clickhouse
        create_clickhouse(div_name,process_name,kafka_server,df_params)

        ###############################################################################
        # create env mqtt_to_kafka
        dotenv_path = Path('../02-mqtt_to_kafka/.env')
        load_dotenv(dotenv_path=dotenv_path)
        
        set_key(dotenv_path, "MQTT_BROKER", mqtt_server)
        set_key(dotenv_path, "MQTT_SUB_TOPIC", f"data/{div_name}/#,status/{div_name}/#,alarm/{div_name}/#,mqtt/{div_name}/#")
        set_key(dotenv_path, "KAFKA_SERVER", f"{kafka_server}:29092,{kafka_server}:39092,{kafka_server}:49092,")

        partition_list = [0,1,2,3,4,5,6,7,8,9]
        for x in partition_list:
            if x == kafka_partition:
                set_key(dotenv_path, f"PARTITION_{x}", process_name)
                break
        
        # restart container
        restart_container("mqtt_to_kafka")
        # error message
        if error_message:
            return error_message
        else:
            return 0 # ok

    except Exception as e:
        print(f"cannot create project:{e}")
        error_message = f"cannot create project:{e}"
        return error_message

def create_db_postgres(db_name):
    script_db = f"""CREATE SCHEMA IF NOT EXISTS {db_name};"""
    try:
        conn = connect_postgres()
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

def create_db_mssql(server, user, password, db_name, port):
    script_db = f"""
    IF NOT EXISTS (SELECT name FROM sys.databases WHERE name = N'{db_name}')
    BEGIN
        CREATE DATABASE [{db_name}]
    END
    """
    try:
        conn = connect_mssql(server, user, password, 'master', port)
        conn.autocommit(True) 
        cursor = conn.cursor()
        cursor.execute(script_db)
    except Exception as e:
        print(f"error create database:{e}")
        error_message = f"error create database:{e}"
        return error_message
    finally:
        cursor.close()
        conn.close()

def create_table_postgres(df,process_name,db_name):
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
        conn = connect_postgres()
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

def create_table_mssql(df,process_name,server,user,password,db_name,port):
    # status
    script1 = f"""
    CREATE TABLE status_{process_name} (
        register_at DATETIME DEFAULT GETDATE(),
        timestamp_device DATETIME,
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
    CREATE TABLE alarm_{process_name} (
        register_at DATETIME DEFAULT GETDATE(),
        timestamp_device DATETIME,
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
    CREATE TABLE data_{process_name} (
                register_at DATETIME DEFAULT GETDATE(),
                timestamp_device DATETIME,
                {sql_cols}
            );
            """
    scripts = f"{script1}{script2}{script3}"
    try:
        conn = connect_mssql(server,user,password,db_name,port)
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

def create_dag(project_id,schedule_data,schedule_status,schedule_alarm):
    # convert schedule to cron
    schedule_dict = {
        "every 1 minute":"* * * * *",
        "every 5 minute":"*/5 * * * *",
        "every 10 minute":"*/10 * * * *",
        "every 30 minute":"*/30 * * * *",
        "every hourly":"@hourly"
    }
    schedule_data = schedule_dict.get(schedule_data)
    schedule_status = schedule_dict.get(schedule_status)
    schedule_alarm = schedule_dict.get(schedule_alarm)

    # dag data
    template_data = Path('../04-airflow/templates/dag01.py')
    with open(template_data, "r") as f:
        lines = f.readlines()
        for i, line in enumerate(lines):
            if line.strip().startswith("project_id ="):
                lines[i] = f'project_id ="{project_id}"\n'
                break
        for i, line in enumerate(lines):
            if line.strip().startswith("schedule_var ="):
                lines[i] = f'schedule_var ="{schedule_data}"\n'
                break

    data_path = Path(f'../04-airflow/dags/{project_id}_data.py')        
    with open(data_path, "w") as f:
        f.writelines(lines)

    # dag status
    template_status = Path('../04-airflow/templates/dag02.py')
    with open(template_status, "r") as f:
        lines = f.readlines()
        for i, line in enumerate(lines):
            if line.strip().startswith("project_id ="):
                lines[i] = f'project_id ="{project_id}"\n'
                break
        for i, line in enumerate(lines):
            if line.strip().startswith("schedule_var ="):
                lines[i] = f'schedule_var ="{schedule_status}"\n'
                break

    status_path = Path(f'../04-airflow/dags/{project_id}_status.py')      
    with open(status_path, "w") as f:
        f.writelines(lines)

    # dag alarm
    template_alarm = Path('../04-airflow/templates/dag03.py')
    with open(template_alarm, "r") as f:
        lines = f.readlines()
        for i, line in enumerate(lines):
            if line.strip().startswith("project_id ="):
                lines[i] = f'project_id ="{project_id}"\n'
                break
        for i, line in enumerate(lines):
            if line.strip().startswith("schedule_var ="):
                lines[i] = f'schedule_var ="{schedule_alarm}"\n'
                break

    alarm_path = Path(f'../04-airflow/dags/{project_id}_alarm.py')      
    with open(alarm_path, "w") as f:
        f.writelines(lines)

def create_clickhouse(div,process,kafka_server,df_col):
    client = get_client(
        host=os.environ['CLICKHOUSE_HOST'],
        port=os.environ['CLICKHOUSE_PORT'],
        username=os.environ['CLICKHOUSE_USER'],
        password=os.environ['CLICKHOUSE_PASSWORD']
        )
    df = df_col.copy()
    df = df[(df['DataType'] == 'col_string') | (df['DataType'] == 'col_float')]
    df['DataType'] = df.apply(lambda row: 'String' if row['DataType'] == 'col_string' else row['DataType'] , axis=1)
    df['DataType'] = df.apply(lambda row: 'UInt32' if row['DataType'] == 'col_float' else row['DataType'] , axis=1)
    
    cols = ",\n  ".join([f"{row.Params} {row.DataType}" for row in df.itertuples(index=False)])
    # data
    data_engine = client.command(f'''
        CREATE TABLE iot_db.data{div}{process}_raw ON CLUSTER replicated_cluster (
        ts DateTime,
        topic String,
        {cols}
        )
        ENGINE = Kafka
        SETTINGS
        kafka_broker_list = '{kafka_server}:29092,{kafka_server}:39092,{kafka_server}:49092',
        kafka_topic_list = 'k_data{div}{process}',
        kafka_group_name = 'ck_data{div}{process}',
        kafka_format = 'JSONEachRow',
        kafka_num_consumers = 1;''')
        
    data_cluster = client.command(f'''
        CREATE TABLE iot_db.data{div}{process} ON CLUSTER replicated_cluster(
        db_time DateTime('Asia/Bangkok') DEFAULT now(),
        ts DateTime,
        topic String,
        {cols}
        )
        ENGINE = ReplicatedMergeTree( '/clickhouse/tables/{{shard}}/iot_db/data{div}{process}','{{replica}}')
        ORDER BY ts;''')
    data_mv = client.command(f'''
        CREATE MATERIALIZED VIEW iot_db.mv_data{div}{process} ON CLUSTER replicated_cluster
        TO iot_db.data{div}{process} AS
        SELECT * FROM iot_db.data{div}{process}_raw;''')
    # status
    status_engine = client.command(f'''
        CREATE TABLE iot_db.status{div}{process}_raw ON CLUSTER replicated_cluster (
        ts DateTime,
        topic String,
        status String,
        )
        ENGINE = Kafka
        SETTINGS
        kafka_broker_list = '{kafka_server}:29092,{kafka_server}:39092,{kafka_server}:49092',
        kafka_topic_list = 'k_status{div}{process}',
        kafka_group_name = 'ck_status{div}{process}',
        kafka_format = 'JSONEachRow',
        kafka_num_consumers = 1;''')
        
    status_cluster = client.command(f'''
        CREATE TABLE iot_db.status{div}{process} ON CLUSTER replicated_cluster(
        db_time DateTime('Asia/Bangkok') DEFAULT now(),
        ts DateTime,
        topic String,
        status String,
        )
        ENGINE = ReplicatedMergeTree( '/clickhouse/tables/{{shard}}/iot_db/status{div}{process}','{{replica}}')
        ORDER BY ts;''')
    status_mv = client.command(f'''
        CREATE MATERIALIZED VIEW iot_db.mv_status{div}{process} ON CLUSTER replicated_cluster
        TO iot_db.status{div}{process} AS
        SELECT * FROM iot_db.status{div}{process}_raw;''')

    # alarm
    alarm_engine = client.command(f'''
        CREATE TABLE iot_db.alarm{div}{process}_raw ON CLUSTER replicated_cluster (
        ts DateTime,
        topic String,
        status String,
        )
        ENGINE = Kafka
        SETTINGS
        kafka_broker_list = '{kafka_server}:29092,{kafka_server}:39092,{kafka_server}:49092',
        kafka_topic_list = 'k_alarm{div}{process}',
        kafka_group_name = 'ck_alarm{div}{process}',
        kafka_format = 'JSONEachRow',
        kafka_num_consumers = 1;''')
        
    alarm_cluster = client.command(f'''
        CREATE TABLE iot_db.alarm{div}{process} ON CLUSTER replicated_cluster(
        db_time DateTime('Asia/Bangkok') DEFAULT now(),
        ts DateTime,
        topic String,
        status String,
        )
        ENGINE = ReplicatedMergeTree( '/clickhouse/tables/{{shard}}/iot_db/alarm{div}{process}','{{replica}}')
        ORDER BY ts;''')
    alarm_mv = client.command(f'''
        CREATE MATERIALIZED VIEW iot_db.mv_alarm{div}{process} ON CLUSTER replicated_cluster
        TO iot_db.alarm{div}{process} AS
        SELECT * FROM iot_db.alarm{div}{process}_raw;''')
    
    # mqtt
    mqtt_engine = client.command(f'''
        CREATE TABLE iot_db.mqtt{div}{process}_raw ON CLUSTER replicated_cluster (
        ts DateTime,
        topic String,
        broker UInt8,
        modbus UInt8,
        mac_id String)
        ENGINE = Kafka
        SETTINGS
        kafka_broker_list = '{kafka_server}:29092,{kafka_server}:39092,{kafka_server}:49092',
        kafka_topic_list = 'k_mqtt{div}{process}',
        kafka_group_name = 'ck_mqtt{div}{process}',
        kafka_format = 'JSONEachRow',
        kafka_num_consumers = 1;''')
        
    mqtt_cluster = client.command(f'''
        CREATE TABLE iot_db.mqtt{div}{process} ON CLUSTER replicated_cluster(
        db_time DateTime('Asia/Bangkok') DEFAULT now(),
        ts DateTime,
        topic String,
        broker UInt8,
        modbus UInt8,
        mac_id String)
        ENGINE = ReplicatedMergeTree( '/clickhouse/tables/{{shard}}/iot_db/mqtt{div}{process}','{{replica}}')
        ORDER BY ts;''')
    
    mqttmv = client.command(f'''
        CREATE MATERIALIZED VIEW iot_db.mv_mqtt{div}{process} ON CLUSTER replicated_cluster
        TO iot_db.mqtt{div}{process} AS
        SELECT * FROM iot_db.mqtt{div}{process}_raw;''')
    
def conn_mqtt(ip):
    client = mqtt.Client()
    try:
        client.connect(ip, 1883, 3)
        client.disconnect()
        st.success("Successfully connected MQTT Broker")
    except Exception as e:
        st.error("cannot connected MQTT broker", icon="❌")

def conn_kafka(ip):
    server = f"{ip}:29092"
    conf_consumer = {
        'bootstrap.servers': server,
        'group.id': 'streamlit',
        'auto.offset.reset': 'earliest'
    }
    consumer = Consumer(conf_consumer)
    try:
        metadata = consumer.list_topics(timeout=3)
        st.success("Successfully connected KAFKA Broker")
    except Exception as e:
        st.error("cannot connected KAFKA broker", icon="❌")

def edit_project():
    st.subheader("🛠️ Edit Project")
    if "edit" not in st.session_state:
        st.session_state.edit = 1
    if 'project_id_edit' not in st.session_state:
        st.session_state.project_id_edit = ''
    
    col1, col2, col3 = st.columns([1, 5, 1])
    with col2:
        # STEP 1
        if st.session_state.edit == 1:
            with st.form("edit1_form", clear_on_submit=False):
                st.subheader("Step 1: Select project")
                conn = connect_postgres()
                query_project = "SELECT project_id, div_name, process,mqtt_server,kafka_server FROM project_tb "
                df_project = execute_query(query_project,conn)
                if len(df_project) == 0:
                    st.warning("No project found. Please add a project first.", icon="⚠️")
                else:
                    df_project_show = st.dataframe(df_project,hide_index=True,use_container_width=True)

                    col1,col2 =st.columns(2)
                    with col1:
                        project_option = df_project['project_id'].tolist()
                        project_select = st.selectbox("Please select project",project_option,key='project_select')
                        st.session_state.project_id_edit = project_select

                col1, col2 = st.columns(2)
                with col1:
                    if st.form_submit_button("Next ➡️"):
                        if len(df_project) > 0:
                            st.session_state.edit = 2
                            st.rerun()
        # STEP 2
        elif st.session_state.edit == 2:
            edit_machine()
        # STEP 3
        elif st.session_state.edit == 3:
            edit_params()
        # STEP 4
        elif st.session_state.edit == 4:
            edit_method()
        # STEP 5
        elif st.session_state.edit == 5:
            edit_external()
        # STEP 6
        elif st.session_state.edit == 6:
            edit_schedule()

def edit_machine():
    error_message = None  
    machines_str = ""
    if "mc_no_edit_list" not in st.session_state:
        st.session_state.mc_no_edit_list = []

    with st.form("edit2_form", clear_on_submit=False):
        st.subheader("Step 2: Edit Machine")
        col1, col2 = st.columns(2)
        with col1:
            machine_input = st.text_input("Machine no.",value="",).lower()
            add_mc_btn = st.form_submit_button("✅Add machine", type="secondary")
            option_mc_del = st.multiselect('Delete Machine',st.session_state.mc_no_edit_list,placeholder="select Machine")
            del_mc_btn = st.form_submit_button("⛔Delete machine", type="secondary")

            if machine_input and add_mc_btn:
                if machine_input not in st.session_state.mc_no_edit_list:
                    st.session_state.mc_no_edit_list.append(machine_input)
                else:
                    error_message = f"Machine '{machine_input}' already added"
                st.rerun()
            if del_mc_btn and option_mc_del:
                for mc in option_mc_del:
                    if mc in st.session_state.mc_no_edit_list:
                        st.session_state.mc_no_edit_list.remove(mc)
                st.rerun()      
        with col2:
            conn = connect_postgres()
            query_mc_no = f"SELECT mc_no FROM machine_tb where project_id ='{st.session_state.project_id_edit}'"
            df_mc_no = execute_query(query_mc_no,conn)
            df_mc_no_list = df_mc_no['mc_no'].tolist()
            st.text("Machines No.")
            machines_str = ",".join(df_mc_no_list)
            st.text(machines_str)

            if st.session_state.mc_no_edit_list:
                st.text("New Machines No.")
                machines_str_new = ",".join(st.session_state.mc_no_edit_list)
                st.text(machines_str_new)

        col1, col2, col3 = st.columns([1, 5, 1])
        with col1:
            back = st.form_submit_button("⬅️ Back",use_container_width=True)
            if back:
                st.session_state.edit = 1
                st.rerun()
        with col3:
            next_btn = st.form_submit_button("Next ➡️",use_container_width=True)
            if next_btn:
                st.session_state.edit = 3
                st.rerun() 

        if error_message:
            st.error(error_message, icon="❌")
            time.sleep(1)
            st.rerun()

def edit_params():
    error_message = None
    if "params_list_edit" not in st.session_state:
        st.session_state.params_list_edit = []
    with st.form("edit3_form", clear_on_submit=False):
        st.subheader("Step 3: Edit Parameter")

        col1, col2 = st.columns(2)
        with col1:
            col1_value = st.text_input("Params name", key="col1_input")
        with col2:
            col2_options = ["col_string", "col_float"]
            col2_value = st.selectbox("Select Data type", col2_options, key="col2_select")

        add_param_btn = st.form_submit_button("✅Add parameter", type="secondary")
        if add_param_btn:
            if col1_value:
                st.session_state.params_list_edit.append({"Params": col1_value, "DataType": col2_value})
        # delete
        delete_checkboxes = []
        if st.session_state.params_list_edit:
            st.write("**Parameters added:**")
            df = pd.DataFrame(st.session_state.params_list_edit)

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
                st.session_state.params_list_edit = [
                    row for i, row in enumerate(st.session_state.params_list_edit) if not delete_checkboxes[i]
                ]
                st.success("Selected rows deleted successfully.")
                st.rerun()

        col1, col2, col3 = st.columns([1, 5, 1])
        with col1:
            back = st.form_submit_button("⬅️ Back",use_container_width=True)
            if back:
                st.session_state.edit = 2
                st.rerun()

        with col3:
            next_btn = st.form_submit_button("Next ➡️",use_container_width=True)
            if next_btn:
                    st.session_state.edit = 4
                    st.rerun()

        # Error message
        if error_message:
            st.error(error_message, icon="❌")
            time.sleep(1)
            st.rerun()

def edit_method():
    error_message = None
    if 'calculate_edit' not in st.session_state:
        st.session_state.calculate_edit = ''
    if 'factor_edit' not in st.session_state:
        st.session_state.factor_edit = ''
    if 'dbext_name_edit' not in st.session_state:
        st.session_state.dbext_name_edit = ''
    if 'dbext_tb_name_edit' not in st.session_state:
        st.session_state.dbext_tb_name_edit = ''

    with st.form("edit4_form", clear_on_submit=False):
        st.subheader("Step 4: Calculation Method")
        col1, col2 = st.columns(2)
        with col1:
            calculate_select = st.selectbox('Select calculate method',('Group data by factor','All data record','Group data by factor && Combine with external data'),key='calculate_select')
            calculate_dict = {
                "Group data by factor":1,
                "All data record":2,
                "Group data by factor && Combine with external data":3
            }
            calculate_select_value = calculate_dict.get(calculate_select)

            conn = connect_postgres()
            query_old_param = f"SELECT col_name FROM col_name_tb where project_id ='{st.session_state.project_id_edit}' and col_type ='col_string'"
            df_old_param = execute_query(query_old_param,conn)
            df_old_param.rename(columns={'col_name': 'Params'}, inplace=True)

            df_new_param = pd.DataFrame(st.session_state.params_list_edit)
     
            if len(df_new_param) > 0:
                df_new_param = df_new_param[df_new_param['DataType'] == "col_string"]
                df_new_param = df_new_param[['Params']]
                df = pd.concat([df_old_param,df_new_param])
                factor = df["Params"].tolist()
            else:
                factor = pd.DataFrame()
                st.session_state.factor_edit = ''

            if calculate_select_value == 1 or calculate_select_value == 3:
                if len(factor) > 0 :
                    factor = df["Params"].tolist()
                    calculate_factor_edit = st.multiselect('Select factor fot separate group data (max 5)',factor,key='keyword_separate_group_data',max_selections = 5)
                    st.session_state.factor_edit = calculate_factor_edit

            st.session_state.calculate_edit = calculate_select_value

        col1, col2, col3 = st.columns([1, 5, 1])
        with col1:
            back = st.form_submit_button("⬅️ Back",use_container_width=True)
            if back:
                st.session_state.edit = 3
                st.rerun()

        with col3:
            next_btn = st.form_submit_button("Next ➡️",use_container_width=True)
            if next_btn:
                if st.session_state.calculate_edit == 3:
                    st.session_state.edit = 5
                else:st.session_state.edit = 6
                st.rerun()

        if error_message:
            st.error(error_message, icon="❌")
            time.sleep(1)
            st.rerun()

def edit_external():
    error_message = None
    if 'dbext_name_edit' not in st.session_state:
        st.session_state.dbext_name_edit = ''
    if 'dbext_tb_name_edit' not in st.session_state:
        st.session_state.dbext_tb_name_edit = ''

    with st.form("edit5_form", clear_on_submit=False):
        st.subheader("Step 5: Edit external database")
        col1, col2 = st.columns(2)
        with col1:
            dbext_db_input = st.text_input("Database Name",value=st.session_state.dbext_name_edit,placeholder='your database')  
            dbext_tb_input = st.text_input("Table Name",value=st.session_state.dbext_tb_name_edit,placeholder='your table')

        col1, col2, col3 = st.columns([1, 5, 1])
        with col1:
            back = st.form_submit_button("⬅️ Back",use_container_width=True)
            if back:
                st.session_state.edit = 4
                st.rerun()
        with col3:
            next_btn = st.form_submit_button("Next ➡️",use_container_width=True)
            if next_btn:
                st.session_state.dbext_name_edit = dbext_db_input
                st.session_state.dbext_tb_name_edit = dbext_tb_input
                st.session_state.edit = 6
                st.rerun()

        if error_message:
            st.error(error_message, icon="❌")
            time.sleep(1)
            st.rerun()

def edit_schedule():
    error_message = None
    if 'schedule_data_edit' not in st.session_state:
        st.session_state.schedule_data_edit = ''
    if 'schedule_status_edit' not in st.session_state:
        st.session_state.schedule_status_edit = ''
    if 'schedule_alarm_edit' not in st.session_state:
        st.session_state.schedule_alarm_edit = ''

    with st.form("edit6_form", clear_on_submit=False):
        st.subheader("Step 6: Edit Schedule")
        col1, col2 = st.columns(2)
        with col1:
            schedule_data = st.selectbox('Select Data Schedule',('every 1 minute','every 5 minute','every 10 minute','every 30 minute', 'every hourly'))
            schedule_status = st.selectbox('Select Status Schedule',('every 1 minute','every 5 minute','every 10 minute','every 30 minute', 'every hourly'))
            schedule_alarm = st.selectbox('Select Alarm Schedule',('every 1 minute','every 5 minute','every 10 minute','every 30 minute', 'every hourly'))

            st.session_state.schedule_data_edit = schedule_data
            st.session_state.schedule_status_edit = schedule_status
            st.session_state.schedule_alarm_edit = schedule_alarm

        col1, col2, col3 = st.columns([1, 5, 1])
        with col1:
            back = st.form_submit_button("⬅️ Back",use_container_width=True)
            if back:
                st.session_state.edit = 4
                st.rerun()

        with col3:
            next_btn = st.form_submit_button("Finish 🎉",use_container_width=True)
            if next_btn:
                error_message = edit_config()
                if error_message == None:
                    st.success("Project edit successfully") 
                    time.sleep(1)
                    st.session_state.edit = 1
                    st.session_state.clear()
                    st.rerun()

                elif error_message !="" and error_message != None:
                    st.error(error_message, icon="❌")
                    time.sleep(1)
                    st.rerun()

def edit_config():
    try:
        ##############################################################################
        project_id = st.session_state.project_id_edit
        ##############################################################################
        # edit mc no
        mc_list_edit = st.session_state.mc_no_edit_list
        if st.session_state.mc_no_edit_list !="":
            for mc in mc_list_edit:
                query1 = f"INSERT INTO machine_tb (machine_id, project_id, mc_no, created_at) \
                    VALUES(nextval('machine_tb_machine_id_seq'::regclass), '{project_id}','{mc}', CURRENT_TIMESTAMP);"
                insert_postgres(query1)
        ##############################################################################
        # edit column
        params_list = st.session_state.params_list_edit
        df_params = pd.DataFrame(params_list)
        
        if st.session_state.params_list_edit !="":
            for index, row in df_params.iterrows():
                query2 = f"INSERT INTO col_name_tb (col_name_id, project_id, col_type, col_name, created_at) \
                    VALUES(nextval('col_name_tb_col_name_id_seq'::regclass), '{project_id}', '{row['DataType']}', '{row['Params']}', CURRENT_TIMESTAMP)"
                insert_postgres(query2) 
        # ##############################################################################
        # edit calculate
        calculate_select_value = st.session_state.calculate_edit
        calculate_factor = st.session_state.factor_edit

        # delete factor before insert
        query3 = f"DELETE FROM calculate_tb WHERE project_id='{project_id}'"
        insert_postgres(query3)
        for factor in calculate_factor:
            query4 = f"INSERT INTO calculate_tb (calculate_id, project_id, data_type, calculate_no, calculate_factor, created_at) \
                VALUES(nextval('calculate_tb_calculate_id_seq'::regclass), '{project_id}', 'data', '{calculate_select_value}', '{factor}', CURRENT_TIMESTAMP)"
            insert_postgres(query4) 
        
        # ##############################################################################
        # insert schedule
        schedule_data = st.session_state.schedule_data_edit
        schedule_status = st.session_state.schedule_status_edit
        schedule_alarm = st.session_state.schedule_alarm_edit

        query5 = f"UPDATE schedule_tb SET schedule = '{schedule_data}', created_at=CURRENT_TIMESTAMP\
                WHERE project_id='{project_id}' and data_type='data' "
        
        query6 = f"UPDATE schedule_tb SET schedule = '{schedule_status}', created_at=CURRENT_TIMESTAMP\
                WHERE project_id='{project_id}' and data_type='status' "
        
        query7 = f"UPDATE schedule_tb SET schedule = '{schedule_alarm}', created_at=CURRENT_TIMESTAMP\
                WHERE project_id='{project_id}' and data_type='alarm' "
        
        insert_postgres(query5) 
        insert_postgres(query6) 
        insert_postgres(query7)

        # ##############################################################################
        # edit ext db
        external_db = st.session_state.dbext_name_edit
        external_tb = st.session_state.dbext_tb_name_edit
        if external_db != None:
            query8 = f"UPDATE external_tb SET external_db = '{external_db}', external_tb = '{external_tb}',  created_at=CURRENT_TIMESTAMP \
                WHERE project_id='{project_id}'"
            insert_postgres(query8)

        # edit DAG
        edit_dag(project_id,schedule_data,schedule_status,schedule_alarm)

        ###############################################################################

    except Exception as e:
        print(f"cannot create project:{e}")
        error_message = f"cannot create project:{e}"
        return error_message

def edit_dag(project_id,schedule_data,schedule_status,schedule_alarm):
    # convert schedule to cron
    schedule_dict = {
        "every 1 minute":"* * * * *",
        "every 5 minute":"*/5 * * * *",
        "every 10 minute":"*/10 * * * *",
        "every 30 minute":"*/30 * * * *",
        "every hourly":"@hourly"
    }
    schedule_data = schedule_dict.get(schedule_data)
    schedule_status = schedule_dict.get(schedule_status)
    schedule_alarm = schedule_dict.get(schedule_alarm)

    # dag data
    with open(f"dags\{project_id}_data.py", "r") as f:
        lines = f.readlines()
        for i, line in enumerate(lines):
            if line.strip().startswith("schedule_var ="):
                lines[i] = f'schedule_var ="{schedule_data}"\n'
                break
    data_path = f"dags\{project_id}_data.py"
    with open(data_path, "w") as f:
        f.writelines(lines)

    # dag status
    with open(f"dags\{project_id}_status.py", "r") as f:
        lines = f.readlines()
        for i, line in enumerate(lines):
            if line.strip().startswith("schedule_var ="):
                lines[i] = f'schedule_var ="{schedule_status}"\n'
                break
    status_path = f"dags\{project_id}_status.py"
    with open(status_path, "w") as f:
        f.writelines(lines)

    # dag alarm
    with open(f"dags\{project_id}_alarm.py", "r") as f:
        lines = f.readlines()
        for i, line in enumerate(lines):
            if line.strip().startswith("schedule_var ="):
                lines[i] = f'schedule_var ="{schedule_alarm}"\n'
                break
    alarm_path = f"dags\{project_id}_alarm.py"
    with open(alarm_path, "w") as f:
        f.writelines(lines)

def api_prodction_data():
    st.write("1.1 Get all production by div and process")
    with st.expander("GET /data/{div}/{process}"):
        st.write("Request url demo:")
        st.json({
            "url": "http://your-api-endpoint/data/your-div/your-process",
            "method": "GET",})
        st.write("Response fields:")
        st.json({
            "db_time": "2025-09-08T16:31:34+07:00",
            "ts": "2025-09-08T16:31:33",
            "topic": "your-mqtt-topic",
            "mc_no": "machine_01",
            "param1": "value1",
            "param2": 123.45,
            "...": "..."})
        st.write("Response codes:")
        st.write("- 200: Successful operation")
        st.write("- 404: Item not found")
        st.write("- 500: Internal server error")

    st.write("1.2 Get all production by div, process, start date, and end date")
    with st.expander("GET /data/{div}/{process}/{start_date}/{end_date}"):
        st.write("Request url demo:")
        st.json({
            "url": "http://your-api-endpoint/data/your-div/your-process/2025-01-01/2025-01-31",
            "method": "GET",})
        st.write("Response fields:")
        st.json({
            "db_time": "2025-09-08T16:31:34+07:00",
            "ts": "2025-09-08T16:31:33",
            "topic": "your-mqtt-topic",
            "mc_no": "machine_01",
            "param1": "value1",
            "param2": 123.45,
            "...": "..."
        })
        st.write("Response codes:")
        st.write("- 200: Successful operation")
        st.write("- 404: Item not found")
        st.write("- 500: Internal server error")

    st.write("1.3 Get all production by div, process, and machine no.")
    with st.expander("GET /data/{div}/{process}/{mc_no}"):
        st.write("Request url demo:")
        st.json({
            "url": "http://your-api-endpoint/data/your-div/your-process/machine_01",
            "method": "GET",})
        st.write("Response fields:")
        st.json({
            "db_time": "2025-09-08T16:31:34+07:00",
            "ts": "2025-09-08T16:31:33",
            "topic": "your-mqtt-topic",
            "mc_no": "machine_01",
            "param1": "value1",
            "param2": 123.45,
            "...": "..."
        })
        st.write("Response codes:")
        st.write("- 200: Successful operation")
        st.write("- 404: Item not found")
        st.write("- 500: Internal server error")

    st.write("1.4 Get all production by div, process,machine no., start date, and end date")
    with st.expander("GET /data/{div}/{process}/{mc_no}/{start_date}/{end_date}"):
        st.write("Request url demo:")
        st.json({
            "url": "http://your-api-endpoint/data/your-div/your-process/machine_01/2025-01-01/2025-01-31",
            "method": "GET",})
        st.write("Response fields:")
        st.json({
            "db_time": "2025-09-08T16:31:34+07:00",
            "ts": "2025-09-08T16:31:33",
            "topic": "your-mqtt-topic",
            "mc_no": "machine_01",
            "param1": "value1",
            "param2": 123.45,
            "...": "..."
        })
        st.write("Response codes:")
        st.write("- 200: Successful operation")
        st.write("- 404: Item not found")
        st.write("- 500: Internal server error")

    st.write("1.5 Get summary data production by div, process")
    with st.expander("GET /data_summary/{div}/{process}"):
        st.write("Request url demo:")
        st.json({
            "url": "http://your-api-endpoint/data_summary/your-div/your-process",
            "method": "GET",})
        st.write("Response fields:")
        st.json({
            "db_time": "2025-09-08T16:31:34+07:00",
            "ts": "2025-09-08T16:31:33",
            "topic": "your-mqtt-topic",
            "mc_no": "machine_01",
            "date": "2025-09-09",
            "param1": "value1",
            "param2": 123.45,
            "...": "..."
        })
        st.write("Response codes:")
        st.write("- 200: Successful operation")
        st.write("- 404: Item not found")
        st.write("- 500: Internal server error")

def admin():
    st.subheader("📝 API Manual")
    st.write("List of API endpoints:")
    st.subheader("1. Production Data API")
    tab1, tab2, tab3, tab4 = st.tabs(["PRODUCTION DATA", "STATUS MACHINE", "ALARM DATA", "DEVICE DATA"])
    with tab1:
        api_prodction_data()

def main_layout():
    st.set_page_config(page_title="MMS 1.0.0",page_icon="💻",layout="wide",initial_sidebar_state="expanded")
    
    # login session
    if "logged_in" not in st.session_state:
        st.session_state.logged_in = False

    if "role" not in st.session_state:
        st.session_state.role = None
    st.markdown("""<h2 style='text-align: center;'>Machine Monitoring System</h2>""", unsafe_allow_html=True)

    col1, col2, col3 = st.columns(3)

    if not st.session_state.logged_in:
        with col2:
            password = st.text_input("Input password", type="password")
            signin_button = st.button("SIGN IN ",key='signin_button',use_container_width=True,type='primary')

            if signin_button:
                if password == os.environ["ADMIN_PASSWORD"]:
                    st.session_state.logged_in = True
                    st.session_state.role = "admin"
                    st.rerun()
                elif password == os.environ["USER_PASSWORD"]:
                    st.session_state.logged_in = True
                    st.session_state.role = "user"
                    st.rerun()
                else:st.toast('DIV OR PASSWORD INCORRECT!', icon='❌')
    else:
        # st.markdown("""<style>.stTabs [role="tablist"] {justify-content: center;}</style>""",unsafe_allow_html=True)
        if st.session_state.role == "admin":
            tab1, tab2, tab3, tab4 = st.tabs(
                ["📊 DASHBOARD", "✨ INSTALL PROJECT", "🛠️ EDIT PROJECT", "📝 ADMIN"]
            )
            with tab1:
                pass
                # dashboard()
            with tab2:
                project_wizzard()
            with tab3:
                edit_project()
            with tab4:
                admin()
        elif st.session_state.role == "user":
            tab1 = st.tabs(["📊 DASHBOARD"])[0]
            with tab1:
                # dashboard()
                pass

if __name__ == "__main__":
    dotenv_file = dotenv.find_dotenv()
    dotenv.load_dotenv(dotenv_file, override=True)
    main_layout()