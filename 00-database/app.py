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

            # conn = connect_postgres()
            # insert_query = """insert into project_tb VALUES(%s, %s, %s, %s, %s, CURRENT_TIMESTAMP);"""
            # data = (project_id,div,process,True,False)
            # cursor = conn.cursor()
            # cursor.execute(insert_query, data)
            # conn.commit()
            # cursor.close()
            # conn.close()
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
        add_schedule()
    elif st.session_state.step == 7:
        final_finish()
            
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
            back = st.form_submit_button("⬅️ Back")
            if back:
                st.session_state.step = 1
                st.rerun()

        with col3:
            next_btn = st.form_submit_button("Next ➡️")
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
    if 'db_type' not in st.session_state:
        st.session_state.db_type = None   
    if 'db_name' not in st.session_state:
        st.session_state.db_name = ''

    with st.form("step3_form", clear_on_submit=False):
        st.subheader("Step 3: Data source")
        col1, col2 = st.columns(2)
        with col1:
            mqtt_server_input = st.text_input("MQTT Server",value=st.session_state.mqtt_server).lower()
            kafka_server_input = st.text_input("KAFKA Server",value=st.session_state.kafka_server).lower()
            db_type_input = st.radio("Database type",["Postgres SQL (free)","Microsoft SQL server"],index=None)
            db_name_input = st.text_input("Database Name",value=st.session_state.db_name).lower()
            
        col1, col2, col3 = st.columns([1, 5, 1])
        with col1:
            back = st.form_submit_button("⬅️ Back")
            if back:
                st.session_state.step = 2
                st.rerun()
        with col3:
            next_btn = st.form_submit_button("Next ➡️")
            if next_btn:
                if mqtt_server_input != "" and kafka_server_input != "":
                    st.session_state.mqtt_server = mqtt_server_input
                    st.session_state.kafka_server = kafka_server_input
                    st.session_state.db_name = db_name_input
                    st.session_state.db_type = db_type_input
                    st.session_state.step = 4
                    st.rerun()
                else:error_message = 'Please fill Mqtt server or Kafka server'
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
            back = st.form_submit_button("⬅️ Back")
            if back:
                st.session_state.step = 3
                st.rerun()
        with col3:
            next_btn = st.form_submit_button("Next ➡️")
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
            col2_options = ["string", "float"]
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
            back = st.form_submit_button("⬅️ Back")
            if back:
                st.session_state.step = 4
                st.rerun()

        with col3:
            next_btn = st.form_submit_button("Next ➡️")
            if next_btn:
                st.session_state.step = 6
                st.rerun()

        # Error message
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
        st.subheader("Step 6: Schedule")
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
            back = st.form_submit_button("⬅️ Back")
            if back:
                st.session_state.step = 5
                st.rerun()

        with col3:
            next_btn = st.form_submit_button("Finish 🚀")
            if next_btn:
                st.session_state.step = 7
                st.rerun()
                
        if error_message:
            st.error(error_message, icon="❌")
            time.sleep(1)
            st.rerun()

def final_finish():
        with st.form("finished_form"):
            st.subheader("✅ Finished!")
            project_id = st.session_state.project_id
            div_name_input = st.session_state.div_name
            process_name_input =  st.session_state.process



            st.success("Installation complete.")
            col1, col2, col3 = st.columns([1, 5, 1])
            with col1:
                if st.form_submit_button("🔄 Home"):
                    st.session_state.clear()
                    st.session_state.step = 1
                    st.rerun() 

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