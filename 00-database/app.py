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

def create_project(div,process):
    try:
        # get last project id
        conn = connect_postgres()
        query = "select project_id from project_tb order by created_at"
        try:
            df = execute_query(query,conn)
            if df.empty:
                project_id = f"{div}1"
            else:
                last_project_id = df.iloc[0].values[0]
                project_id = int(last_project_id[3:5])+1
                project_id = f"{div}{project_id}"
        except Exception as e:
            print(f"error insert project to db:{e}")
        
        conn = connect_postgres()
        insert_query = """insert into project_tb VALUES(%s, %s, %s, %s, %s, CURRENT_TIMESTAMP);"""
        data = (project_id,div,process,True,False)
        cursor = conn.cursor()
        cursor.execute(insert_query, data)
        conn.commit()
        cursor.close()
        conn.close()
        st.success('Create project ID success', icon="✅")
        time.sleep(1)
        st.rerun()
    except Exception as e:
        print(f"error insert project to db:{e}")

def dashboard():
    pass

def add_project():
    # project name
    st.subheader("➕Add new project")
    with st.form("add_project"):
        col1,col2= st.columns(2)
        with col1:
            div_name_input = st.text_input("Divsion name",value="").lower()
            process_name_input = st.text_input("Process name",value="").lower()
        submit1 = st.form_submit_button("Submit")

        if submit1:
            result = check_project(div_name_input,process_name_input)
            if result==1: # can create
                create_project(div_name_input,process_name_input)
            elif result==2:
                st.error('Project already created', icon="❌")
                time.sleep(1)
                st.rerun()
            elif result==3:
                st.error('Connection database error', icon="❌")
                time.sleep(1)
                st.rerun()
            else:
                st.error('Please contact MIC team', icon="❌")
                time.sleep(1)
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
                add_project()
            with tab3:
                config_project()
            with tab4:
                admin()
        elif st.session_state.role == "user":
            tab1 = st.tabs(["📊 DASHBOARD"])[0]
            with tab1:
                pass

if __name__ == "__main__":
    dotenv_file = dotenv.find_dotenv()
    dotenv.load_dotenv(dotenv_file, override=True)
    main_layout()