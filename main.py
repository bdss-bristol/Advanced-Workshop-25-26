from concurrent.futures import ThreadPoolExecutor
from time import sleep
from streamlit import session_state
from processor import *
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
            st.checkbox("Add timestamp", key="add_timestamp")

            if session_state.use_ssl:
                ssl_cols = st.columns(2)
                with ssl_cols[0]:
                    st.text_input("Enter username:", key="username")
                with ssl_cols[1]:
                    st.text_input("Enter password:", key="password", type="password")

            st.selectbox("View as", ("Table", "Bar chart", "Time series"), key="view")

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
    stream_processor = StreamDFProcessor(
        topic=st.session_state.topic,
        server=st.session_state.server,
        query=st.session_state.query,
        use_ssl=st.session_state.use_ssl,
        username=st.session_state.username if "username" in st.session_state.keys() else None,
        password=st.session_state.password if "password" in st.session_state.keys() else None,
        add_timestamp=st.session_state.add_timestamp,
    )

    gen = stream_processor.update_df()

    st.text(st.session_state.query)
    placeholder = st.empty()

    # STOP button (will return to the input form)
    def _stop():
        st.session_state.started = False

    # show stop button. We use on_click so Streamlit sets the flag and reruns.
    if st.button("Stop Streaming", on_click=_stop):
        # attempt to politely stop the processor if it supports it
        try:
            stream_processor.stop()
        except Exception:
            pass
        st.rerun()

    st.write("Listening for messages...")

    # read generator output; break if user pressed stop (started -> False)
    for output in gen:
        # if stop was pressed while generator was running, break out
        if not st.session_state.started:
            try:
                # try to give processor a chance to close resources
                stream_processor.stop()
            except Exception:
                pass
            placeholder.text("Streaming stopped by user.")
            break

        if output.status == ProcessResult.ERROR:
            placeholder.text(output.output)
            break

        if output.status == ProcessResult.MSG:
            st.write(output.output)
            continue

        df = output.output

        if session_state.view == "Table":
            placeholder.dataframe(df)
        elif session_state.view == "Bar chart":
            # guard for missing columns
            try:
                x_col = df.select_dtypes(include=["object"]).columns[0]
                y_col = df.select_dtypes(include=["number"]).columns[0]
            except Exception:
                st.info("Waiting for messages to infer columns...")
                continue
            placeholder.bar_chart(df, x=x_col, y=y_col)

        elif session_state.view == "Time series":
            placeholder.line_chart(df)

if __name__ == '__main__':
    dashboard_loop()
