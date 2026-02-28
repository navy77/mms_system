import asyncio
import json
from fastapi import FastAPI, Request,HTTPException
from aiokafka import AIOKafkaConsumer
from sse_starlette.sse import EventSourceResponse
import os ,uuid
import dotenv
from fastapi.middleware.cors import CORSMiddleware
from database import conn_postgres,client
import pandas as pd 
from datetime import datetime
import pytz
import warnings
from collections import defaultdict

warnings.filterwarnings('ignore')


app = FastAPI()
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

queue = asyncio.Queue(maxsize=20000)

dotenv.load_dotenv()
# KAFKA_TOPIC = os.getenv("KAFKA_TOPIC_1")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC").split(",")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_SERVER")
topic_queues = {topic: asyncio.Queue(maxsize=20000) for topic in KAFKA_TOPIC}

# Kafka Consumer
async def consume_kafka():
    consumer = AIOKafkaConsumer(
        *KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id="sse-dashboard-group",
        auto_offset_reset="latest",
        enable_auto_commit=True,
        auto_commit_interval_ms=5000,
        max_poll_interval_ms=600000,
        session_timeout_ms=30000,
        heartbeat_interval_ms=10000,
        value_deserializer=lambda m: json.loads(m.decode("utf-8"))
    )
    await consumer.start()
    try:
        async for msg in consumer:
            topic = msg.topic
            if topic in topic_queues:
                try:
                    topic_queues[topic].put_nowait(msg.value)
                    # queue.put_nowait(msg.value)
                except asyncio.QueueFull:
                    pass
    finally:
        await consumer.stop()


# SSE endpoint
# @app.get("/stream")
# async def stream(request: Request):

#     async def event_generator():
#         while True:
#             if await request.is_disconnected():
#                 break

#             await asyncio.sleep(5)
#             batch = []
#             try:
#                 while True:
#                     batch.append(queue.get_nowait())
#             except asyncio.QueueEmpty:
#                 pass
#             if batch:
#                 df = pd.DataFrame(batch)
#                 topic = df['topic'].iloc[0].split("/")[0]
#                 if topic in ['status','alarm']:
#                     df = clean_status(df)
#                 json_data = df.to_json(orient="records")
#                 yield {"data": json_data}
#                 print(df.head(10))
#     return EventSourceResponse(event_generator())

@app.get("/stream/{topic}")
async def stream(topic: str, request: Request):
    if topic not in topic_queues:
        raise HTTPException(status_code=404, detail="Topic not found")

    queue = topic_queues[topic]

    async def event_generator():
        while True:
            if await request.is_disconnected():
                break
            await asyncio.sleep(5)
            batch = []
            try:
                while True:
                    batch.append(queue.get_nowait())
            except asyncio.QueueEmpty:
                pass

            if batch:
                df = pd.DataFrame(batch)
                topic = df['topic'].iloc[0].split("/")[0]
                if topic in ['status','alarm']:
                    df = clean_status(df)
                    print(df.head(5))
                json_data = df.to_json(orient="records")
                yield {"data": json_data}

    return EventSourceResponse(event_generator())
# ----------------------
# Startup
# ----------------------
@app.on_event("startup")
async def startup():
    global div,process
    project_id = "mic01"
    query= f"SELECT div_name,process FROM project_tb WHERE project_id = '{project_id}'"
    conn = conn_postgres
    df = pd.read_sql_query(query,conn)
    div = df.iloc[0,0]
    process = df.iloc[0,1]

    # get device status
    asyncio.create_task(get_deice_status())
    # get data from kafka
    asyncio.create_task(consume_kafka())

async def get_deice_status():
    global df_device_status
    while True:
        df_device_status = device_status(div, process)
        await asyncio.sleep(360)  

# clean data status & alarm
def clean_status(df):
    try:
        df = df.copy()
        df['mc_no'] = df['topic'].str.split("/").str[3]
        df = pd.merge(df,df_device_status,on='mc_no',how='left')
        # df = df.fillna(0)
        df['status'] = df.apply(lambda row: row['status'] if row['device_status'] == 1 else 'error', axis=1)
        df = df.fillna(0)
        df = df[['ts','mc_no','topic', 'status']]
        df['ts'] = pd.to_datetime(df['ts'], errors='coerce')
        df['ts'] = df['ts'].dt.strftime('%Y-%m-%dT%H:%M:%S')
        
        df['status'] = df.apply(lambda row: row['status'] if row['status'] != 0 else 'no-data', axis=1)
        df['topic'] = df.apply(lambda row: row['topic'] if row['topic'] != 0 else '-', axis=1)
        return df

    except Exception as e:
        raise print(f"Cannot calculate {e}")

def device_status(div,process):
    try:
        query = f"SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY topic ORDER BY ts DESC)AS rn FROM iot_db.mqtt{div}{process}) WHERE rn = 1"
        result = client.query(query)
        column_names = result.column_names
        rows = result.result_rows
        mqtt = [dict(zip(column_names, row)) for row in rows]
        df_mqtt = pd.DataFrame(mqtt)
        df_mqtt['mc_no'] = df_mqtt['topic'].str.split("/").str[3]
        df_mqtt = df_mqtt[['ts','mc_no','topic','broker']]

        # find all mc from database
        conn = conn_postgres
        query_project_id = f"SELECT project_id FROM project_tb WHERE process = '{process}'"
        project_id = pd.read_sql_query(query_project_id,conn).iloc[0,0]
        query_mc_no = f"SELECT mc_no FROM machine_tb WHERE project_id = '{project_id}'"
        df_mc_all = pd.read_sql_query(query_mc_no,conn)

        df = pd.merge(df_mc_all,df_mqtt,on='mc_no', how='left')
        df = df.fillna(0)

        current_time = datetime.now(pytz.timezone("Asia/Bangkok")).strftime('%Y-%m-%d %H:%M:%S')
        df["current_time"] = current_time
        df['current_time'] = pd.to_datetime(df['current_time'])
        df['ts'] = pd.to_datetime(df['ts'])
        df['ts'] = df['ts'].dt.tz_localize(None)
        
        df['diff'] = df["current_time"] - df["ts"]
        df['diff'] = df['diff'].fillna(pd.Timedelta(-1))
        df['judge'] = df['diff'].apply(lambda x: 0 if x > pd.Timedelta(minutes=6) else 1)
        df['device_status'] = df.apply(lambda row: 1 if (row['broker'] == 1) & (row['judge']==1) else 0,axis=1)
        df = df[['mc_no','device_status']]
        return df
    except Exception as e:
        raise print(f"Cannot get device status {e}")