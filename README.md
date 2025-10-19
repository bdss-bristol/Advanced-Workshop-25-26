## Overview
This is an early version of an app that allows querying a Kafka stream with SQL queries.
The app provides different views for the data, currently including: Table and Bar chart.

## Launch instructions
- Launch it with streamlit:
`streamlit run main.py`

## Use instructions
- For now, only 1 dashboard is available per browser window. 
- In your browser, fill in the topic name, bootstrap server and query.
- If the cluster uses SSL, tick the box and enter the key and secret.
- You can enter SQL queries over the stream; treat it as a table named `stream` where the json fields in each event are the column names. As such, queries can look like:
  `SELECT count(*) FROM stream WHERE json_col>5`
- You can also select to enrich your stream with a timestamp (system). 
- Select how you would like to view your data: Table or Bar chart. In bar chart mode, the x and y column 
will be automatically inferred as data comes in. Queries for bar chart may look like:
`SELECT itemid, COUNT(*) AS num_orders FROM stream GROUP BY itemid;`.
