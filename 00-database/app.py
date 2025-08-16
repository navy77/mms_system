import streamlit as st
import os
import dotenv
import subprocess
import pandas as pd
import psycopg2
import warnings
import time
from datetime import datetime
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
    
def dashboard():
    a,b,c,d= st.columns(4)
    # c, d = st.columns(2)

    a.metric("Total Project", 1, border=True)
    b.metric("Total Machine", 1000, border=True)

    c.metric("Overall System  %EFF", "100 %", border=True)
    d.metric("Overall Network  %EFF", "100 %", border=True)

def project_wizzard():
    if "step" not in st.session_state:
        st.session_state.step = 1
    st.subheader("🔧 Installation Project")
    # STEP 1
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
        add_schedule()
    # elif st.session_state.step == 8:
    #     error_message = final_config() # create database/table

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
            mqtt_server_input = st.text_input("MQTT Server",value=st.session_state.mqtt_server).lower()
            kafka_server_input = st.text_input("KAFKA Server",value=st.session_state.kafka_server).lower()
            kafka_partition = st.number_input("kafka partition",min_value=0,max_value=4,step=1,value=st.session_state.kafka_partition)
            options = ["Postgres SQL (free)", "Microsoft SQL server"]
            db_type_index = st.session_state.db_type if st.session_state.db_type is not None else 0
            db_type_input = st.radio("Database type",options,index=db_type_index)
            db_server_input = st.text_input("Database Server",value=st.session_state.db_server).lower()
            db_port_input = st.text_input("Database Port",value=st.session_state.db_port,placeholder='5434')
            db_user_input = st.text_input("Database Username",value=st.session_state.db_user,placeholder='postgres')
            df_password_input = st.text_input("Database Password",value=st.session_state.db_password,type="password",placeholder='postgres')
            db_name_input = st.text_input("Database Name",value=st.session_state.db_name).lower()

        col1, col2, col3 = st.columns([1, 5, 1])
        with col1:
            back = st.form_submit_button("⬅️ Back",use_container_width=True)
            if back:
                st.session_state.step = 2
                st.rerun()
        with col3:
            next_btn = st.form_submit_button("Next ➡️",use_container_width=True)
            if next_btn:
                if mqtt_server_input != "" and kafka_server_input != "" and db_name_input !="" and db_server_input !="":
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
                    st.rerun()
                else:error_message = 'Please fill Mqtt server or Kafka serve or Database name'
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
                st.session_state.step = 7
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
        st.subheader("Step 7: Schedule")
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
            st.session_state.clear()
            st.session_state.step = 1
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
        # db name
        db_name = st.session_state.db_name
        db_type_index =  st.session_state.db_type # 0:postgres,1:mssql

        data_type_list = ['data','status','alarm']
        for data_type in data_type_list:
            query8 = f"INSERT INTO record_tb (record_id, project_id, db_type, db_name, data_type, tb_name, created_at)\
                VALUES(nextval('record_tb_record_id_seq'::regclass), '{project_id}', '{db_type_index}', '{db_name}', '{data_type}', '{data_type}{div_name}{process_name}{project_id}', CURRENT_TIMESTAMP)"
            insert_postgres(query8)

        # kafka topic
        kafka_type_list = ['data','mqtt','status','mqtt','alarm','mqtt']
        kafka_partition = st.session_state.kafka_partition
        for kafka_type in kafka_type_list:
            query9 = f"INSERT INTO kafka_tb (kafka_id, project_id, data_type, kafka_topic, kafka_partition, previous_offset, created_at) \
                VALUES(nextval('kafka_tb_kafka_id_seq'::regclass), '{project_id}', '{kafka_type}', 'k_{kafka_type}{div_name}{process_name}', '{kafka_partition}', 0, CURRENT_TIMESTAMP)"
            insert_postgres(query9)

        # create database
        create_db_postgres(db_name)
        # create table
        err_create_tb = create_table_postgres(df_params,process_name,db_name)

        error_message = err_create_tb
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
   
def config_project():
    pass

def admin():
    pass

def main_layout():
    st.set_page_config(
        page_title="MMS 1.0.0",
        page_icon="💻",
        layout="wide",
        initial_sidebar_state="expanded",
    )

    # login session
    if "logged_in" not in st.session_state:
        st.session_state.logged_in = False

    if "role" not in st.session_state:
        st.session_state.role = None
    st.markdown("""<h1 style='text-align: center;'>Machine Monitoring System</h1>""", unsafe_allow_html=True)

    col1, col2, col3 = st.columns(3)

    if not st.session_state.logged_in:
        with col2:
            password = st.text_input("Input password", type="password")
            signin_button = st.button("SIGN IN ",key='signin_button',use_container_width=True)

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
        if st.session_state.role == "admin":
            tab1, tab2, tab3, tab4 = st.tabs(["📊 DASHBOARD", "✨ ADD PROJECT", "🛠️ CONFIG PROJECT", "📝 ADMIN"])
            with tab1:
                dashboard()
            with tab2:
                project_wizzard()
            with tab3:
                config_project()
            with tab4:
                admin()
        elif st.session_state.role == "user":
            tab1 = st.tabs(["📊 DASHBOARD"])[0]
            with tab1:
                dashboard()

if __name__ == "__main__":
    dotenv_file = dotenv.find_dotenv()
    dotenv.load_dotenv(dotenv_file, override=True)
    main_layout()