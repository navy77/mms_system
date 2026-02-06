import streamlit as st

def main_layout():
    st.set_page_config(page_title="MMS v1.0",page_icon="💻",layout="wide",initial_sidebar_state="expanded")
    st.markdown("""<h1 style='text-align: center;'>Machine Monitoring System</h1>""", unsafe_allow_html=True)
    pages = {
        "💻 MMS v1.0": [
            st.Page("01_install.py", title="✨ Install Project"),
            st.Page("02_edit.py", title="🛠️ Edit Project"),
            st.Page("03_monitor.py", title="📊 Monitor Project")
        ],
    }
    pg = st.navigation(pages)
    pg.run()

if __name__ == "__main__":
    main_layout()