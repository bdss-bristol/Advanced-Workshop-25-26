from concurrent.futures import ThreadPoolExecutor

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
        # Input fields (only show before streaming starts)
        input_cols = st.columns(2)
        with input_cols[0]:
            topic_name = st.text_input("Enter topic name:", key="topic")
        with input_cols[1]:
            server_name = st.text_input("Enter bootstrap.server:", key="server")

        query = st.text_input("Enter SQL query over stream:", key="query")

        # Button to start streaming
        if st.button("Start Streaming"):
            if not st.session_state.topic or not st.session_state.server or not st.session_state.query:
                st.info("Please fill in all fields to start streaming.")
            else:
                # Save values and mark as started
                st.session_state.started = True
                st.session_state.topic_name = st.session_state.topic
                st.session_state.server_name = st.session_state.server
                st.session_state.query_text = st.session_state.query
                st.rerun()  # rerun to hide input fields
        return

    # Once started, hide inputs and begin streaming
    stream_processor = processor.StreamDFProcessor(
        st.session_state.topic_name,
        st.session_state.server_name,
        st.session_state.query_text
    )

    gen = stream_processor.update_df()

    st.text(st.session_state.query_text)
    placeholder = st.empty()
    st.write("Listening for messages...")

    for df in gen:
        placeholder.dataframe(df)


if __name__ == '__main__':

    dashboard_loop()