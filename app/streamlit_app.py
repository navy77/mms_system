import streamlit as st
import os
import dotenv
import warnings


def main_layout():
    st.set_page_config(page_title="MMS v1.0",page_icon="💻",layout="wide",initial_sidebar_state="expanded")
    st.markdown("""<h1 style='text-align: center;'>Machine Monitoring System</h1>""", unsafe_allow_html=True)

    # login session
    if "logged_in" not in st.session_state:
        st.session_state.logged_in = False
    if "role" not in st.session_state:
        st.session_state.role = None

    # login
    col1, col2, col3 = st.columns(3)
    if not st.session_state.logged_in:
        with col2:
            with st.form("login_form"):
                password = st.text_input("Input password", type="password")
                signin_btn = st.form_submit_button("SIGN IN",type="secondary",use_container_width=True)
                if signin_btn:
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
            pages = {
                "💻 MMS v1.0": [
                    st.Page("01_install.py", title="✨ Install Project"),
                    st.Page("02_edit.py", title="🛠️ Edit Project"),
                    st.Page("03_monitor.py", title="📊 Monitor Project"),
                    st.Page("04_monitor_system.py", title="📈 Monitor System"),
                    st.Page("05_config.py", title="⚙️ Configure Project"),

                    # st.Page(log_out, title="Log Out")
                ],
            }
            pg = st.navigation(pages)
            pg.run()
        elif st.session_state.role == "user":
            pages = {
                "💻 MMS v1.0": [
                    st.Page("03_monitor.py", title="📊 Monitor Project"),
                    st.Page("04_monitor_system.py", title="📈 Monitor System"),
                ],
            }
            pg = st.navigation(pages)
            pg.run()


if __name__ == "__main__":
    warnings.filterwarnings('ignore')
    dotenv_file = dotenv.find_dotenv()
    dotenv.load_dotenv(dotenv_file, override=True)
    main_layout()
