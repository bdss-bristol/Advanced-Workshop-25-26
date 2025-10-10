## Overview
This is an early version of an app that allows querying a Kafka stream with SQL queries.

## Launch instructions
- Launch it with streamlit:
`streamlit run main.py`

## Use instructions
- For now, only 1 dashboard is available per browser window. 
- In your browser, fill in the topic name, bootstrap server and query.
- If the cluster uses SSL, tick the box and enter the key and secret.
- You can enter SQL queries over the stream; treat it as a table named `stream` where the json fields in each event are the column names. As such, queries can look like:
  `SELECT count(*) FROM stream WHERE json_col>5`
