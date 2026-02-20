import streamlit as st
import dotenv
import os 
import warnings
import time
st.subheader("⚙️ Configure Project")

def update_database_config():
    with st.form("database_config_form"):
        st.subheader("Database")
        database_ip = st.text_input("Database IP",value=os.getenv("POSTGRES_HOST"))
        database_port = st.text_input("Database Port",value=os.getenv("POSTGRES_PORT"))
        Database_username = st.text_input("Database Username",value=os.getenv("POSTGRES_USER"))
        database_password = st.text_input("Database Password",value=os.getenv("POSTGRES_PASSWORD"),type="password")
        database_name = st.text_input("Database Name",value=os.getenv("POSTGRES_DB"))

        update_db = st.form_submit_button("Update Database Config",type="primary")
        if update_db:
            confirm_db(database_ip, database_port, Database_username, database_password, database_name)

def update_clickhouse_config():
    with st.form("clickhouse_config_form"):
        st.subheader("Clickhouse")
        clickhouse_ip = st.text_input("Clickhouse IP",value=os.getenv("CLICKHOUSE_HOST"))
        clickhouse_port = st.text_input("Database Port",value=os.getenv("CLICKHOUSE_PORT"))
        clickhouse_username = st.text_input("Clickhouse Username",value=os.getenv("CLICKHOUSE_USER"))
        clickhouse_password = st.text_input("Clickhouse Password",value=os.getenv("CLICKHOUSE_PASSWORD"),type="password")
        clickhouse_name = st.text_input("Clickhouse Database Name",value=os.getenv("CLICKHOUSE_DB"))

        update_ch = st.form_submit_button("Update Clickhouse Config",type="primary")
        if update_ch:
            confirm_ch(clickhouse_ip, clickhouse_port, clickhouse_username, clickhouse_password, clickhouse_name)


@st.dialog("Please input password")
def confirm_db(database_ip, database_port, Database_username, database_password, database_name):
    # st.write("Please input password")
    password = st.text_input("Password",type="password")
    update_db_btn = st.button("Confirm")
    if update_db_btn and password == os.getenv("ADMIN_PASSWORD"):
        st.success("Password correct!")
        dotenv.set_key(dotenv_file, "POSTGRES_HOST", database_ip)
        dotenv.set_key(dotenv_file, "POSTGRES_PORT", database_port)
        dotenv.set_key(dotenv_file, "POSTGRES_USER", Database_username)
        dotenv.set_key(dotenv_file, "POSTGRES_PASSWORD", database_password)
        dotenv.set_key(dotenv_file, "POSTGRES_DB", database_name)
        time.sleep(1)
        st.rerun()
    else:
        st.error("Incorrect password. Please try again.")

@st.dialog("Please input password")
def confirm_ch(clickhouse_ip, clickhouse_port, clickhouse_username, clickhouse_password, clickhouse_name):
    # st.write("Please input password")
    password = st.text_input("Password",type="password")
    update_db_btn = st.button("Confirm")
    if update_db_btn and password == os.getenv("ADMIN_PASSWORD"):
        st.success("Password correct!")
        dotenv.set_key(dotenv_file, "CLICKHOUSE_HOST", clickhouse_ip)
        dotenv.set_key(dotenv_file, "CLICKHOUSE_PORT", clickhouse_port)
        dotenv.set_key(dotenv_file, "CLICKHOUSE_USER", clickhouse_username)
        dotenv.set_key(dotenv_file, "CLICKHOUSE_PASSWORD", clickhouse_password)
        dotenv.set_key(dotenv_file, "CLICKHOUSE_DB", clickhouse_name)
        time.sleep(1)
        st.rerun()
    else:
        st.error("Incorrect password. Please try again.")

def main():
    col1,col2 = st.columns(2)
    with col1:
        update_database_config()
    with col2:
        update_clickhouse_config()

if __name__ == "__main__":
    warnings.filterwarnings('ignore')
    conn = st.connection(name="postgres",type="sql",ttl=600)
    dotenv_file = dotenv.find_dotenv()
    dotenv.load_dotenv(dotenv_file, override=True)
    main()
