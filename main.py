from concurrent.futures import ThreadPoolExecutor
from time import sleep

from streamlit import session_state

import processor
import streamlit as st

# --- Streamlit page setup ---
st.set_page_config(page_title="Streamalyze", layout="wide")
st.title("Streamalyze")

params = {}

def dashboard_loop():

    # Check if streaming has started
    if "started" not in st.session_state:
        st.session_state.started = False

    if not st.session_state.started:
        st.checkbox("Use SSL", key="use_ssl")
        with st.form("view_form"):

            # input fields for stream
            input_cols = st.columns(2)
            with input_cols[0]:
                st.text_input("Enter topic name:", key="topic")
            with input_cols[1]:
                st.text_input("Enter bootstrap.server:", key="server")

            st.text_input("Enter SQL query over stream:", key="query")

            if session_state.use_ssl:
                ssl_cols = st.columns(2)
                with ssl_cols[0]:
                    st.text_input("Enter username:", key="username")
                with ssl_cols[1]:
                    st.text_input("Enter password:", key="password",type="password")

            st.selectbox("View as",("DataFrame","Bar chart"),key="view")

            submitted = st.form_submit_button("Start Streaming")


        # Button to start streaming
        if submitted:
            # validation using session_state values
            if (not st.session_state.get("topic")
                    or not st.session_state.get("server")
                    or not st.session_state.get("query")
            ):
                st.info("Please fill in all fields to start streaming.")
            else:
                st.session_state.started = True
                st.rerun()
        return

    # Once started, hide inputs and begin streaming
    stream_processor = processor.StreamDFProcessor(
        topic = st.session_state.topic,
        server = st.session_state.server,
        query = st.session_state.query,
        use_ssl = st.session_state.use_ssl,
        username = st.session_state.username if "username" in st.session_state.keys() else None,
        password = st.session_state.password if "password" in st.session_state.keys() else None,
    )

    gen = stream_processor.update_df()

    st.text(st.session_state.query)
    placeholder = st.empty()
    st.write("Listening for messages...")


    for df in gen:
        if session_state.view == "DataFrame":
            placeholder.dataframe(df)
        elif session_state.view == "Bar chart":

            x_col = df.select_dtypes(include=["object"]).columns[0]
            y_col = df.select_dtypes(include=["number"]).columns[0]
            if not x_col or not y_col:
                st.info("Waiting for messages to infer columns...")
                continue

            placeholder.bar_chart(df, x=x_col, y=y_col)


if __name__ == '__main__':

    dashboard_loop()