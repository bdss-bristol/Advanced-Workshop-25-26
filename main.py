from concurrent.futures import ThreadPoolExecutor

import processor
import streamlit as st

# --- Streamlit page setup ---
st.set_page_config(page_title="Streamalyze", layout="wide")
st.title("Streamalyze")

params = {}

def dashboard_loop():

    query = st.text_input("Enter SQL query over stream:")
    if not query:
        st.info("Please enter a query to start streaming.")
        return

    stream_processor = processor.StreamDFProcessor("rt.emotions-recorded.v1","localhost:9093",query)
    gen = stream_processor.update_df()

    placeholder = st.empty()  # container that updates with messages

    st.write("Listening for messages...")

    # Iterate generator — blocks until the next df is yielded
    for df in gen:

        placeholder.dataframe(df)


if __name__ == '__main__':

    dashboard_loop()



"""
    SELECT 
    emotion,
    COUNT(DISTINCT id) AS unique_id_count
FROM 
    stream
GROUP BY 
    emotion
ORDER BY 
    unique_id_count DESC;

    """