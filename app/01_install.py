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
            kafka_check = st.form_submit_button("✅Test KAFKA Connectionn", type="secondary")
            if kafka_check:
                conn_kafka(kafka_server_input)

            db_server_input = st.text_input("Database Server",value=st.session_state.db_server)
            db_port_input = st.text_input("Database Port",value=st.session_state.db_port,placeholder='')
            db_user_input = st.text_input("Database Username",value=st.session_state.db_user,placeholder='')
            df_password_input = st.text_input("Database Password",value=st.session_state.db_password,type="password",placeholder='')
            db_check = st.form_submit_button("✅Test Database Connectionn", type="secondary")
            if db_check:
                conn_postgres(db_server_input,db_port_input,db_user_input,df_password_input)

        col1, col2, col3 = st.columns([1, 5, 1])
        with col1:
            back = st.form_submit_button("⬅️ Back",use_container_width=True)
            if back:
                st.session_state.step = 2
                st.rerun()
        with col3:
            next_btn = st.form_submit_button("Next ➡️",use_container_width=True)
            if next_btn:
                if mqtt_server_input != "" and kafka_server_input != ""  and db_server_input !=""  and db_port_input !="" and db_user_input !="" and df_password_input !="":
                    st.session_state.mqtt_server = mqtt_server_input
                    st.session_state.kafka_server = kafka_server_input
                    st.session_state.db_server = db_server_input
                    st.session_state.db_port = db_port_input
                    st.session_state.db_user = db_user_input
                    st.session_state.db_password = df_password_input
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
        print(e)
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

def projec_tb():
    try:
                project_id = st.session_state.projec
                
                t_id
        div_name = st.session_state.div_name
        process_name =  st.session_state.process
        mqtt_server = st.session_state.mqtt_server
        kafka_server = st.session_state.kafka_server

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

    except Exception as e:
        print(f"cannot create project:{e}")
        error_message = f"cannot create project:{e}"
        return error_message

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