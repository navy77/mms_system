import asyncio
import json
from fastapi import FastAPI, Request,HTTPException,status
from fastapi.responses import StreamingResponse
from aiokafka import AIOKafkaConsumer
import dotenv
from fastapi.middleware.cors import CORSMiddleware
import os
import pandas as pd 
from datetime import datetime
from database import conn_postgres,client
import pytz
import re
import warnings


warnings.filterwarnings('ignore')
dotenv.load_dotenv()
app = FastAPI()
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

KAFKA_BOOTSTRAP = os.getenv("KAFKA_SERVER")
df_device_status = pd.DataFrame()


def format_sse_message(data: list) -> str:
    return f"data: {json.dumps(data)}\n\n"


@app.get("/stream/{topic}")
async def stream_events(topic: str, request: Request):
    checker_consumer = AIOKafkaConsumer(
        bootstrap_servers=KAFKA_BOOTSTRAP
    )
    await checker_consumer.start()
    try:
        existing_topics = await checker_consumer.topics()
        if topic not in existing_topics:
            print(f"Error: Topic '{topic}' not found in Kafka Cluster.")
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail=f"Kafka topic '{topic}' does not exist on the broker."
            )
    finally:
        await checker_consumer.stop()

    async def event_generator():
        consumer = AIOKafkaConsumer(
            topic,
            bootstrap_servers=KAFKA_BOOTSTRAP,
            value_deserializer=lambda v: json.loads(v.decode('utf-8')),
            auto_offset_reset='latest'
        )
        await consumer.start()
        try:
            while True:
                latest_data_map = {}

                end_time = asyncio.get_event_loop().time() + 5.0
                while asyncio.get_event_loop().time() < end_time:
                    if await request.is_disconnected():
                        break
                    try:
                        remaining_time = end_time - asyncio.get_event_loop().time()
                        if remaining_time <= 0:
                            break
                        msg = await asyncio.wait_for(consumer.getone(), timeout=max(0.1, remaining_time))
                        msg_value = msg.value
                        cache_key = msg_value.get("topic")

                        if cache_key:
                            latest_data_map[cache_key] = msg_value

                    except asyncio.TimeoutError:
                        continue

                if await request.is_disconnected():
                    print("Client disconnected.")
                    break

                if latest_data_map:
                    output_batch = list(latest_data_map.values())
                    if topic[2] == 'd':
                        yield format_sse_message(output_batch)
                    else:
                        df_raw = pd.DataFrame(output_batch)
                        df = clean_status(df_raw)
                        output_batch = df.values.tolist()

                        yield format_sse_message(output_batch)
                else:
                    yield ": ping\n\n"
        finally:
            print("Cleaning up Kafka consumer...")
            await consumer.stop()

    return StreamingResponse(
        event_generator(), 
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "Connection": "keep-alive"}
    )

# Startup
# ----------------------
@app.on_event("startup")
async def startup():
    global div,process,df_device_status

    project_id = os.getenv("PROJECT_ID")
    query= f"SELECT div_name,process FROM project_tb WHERE project_id = '{project_id}'"
    conn = conn_postgres
    df = pd.read_sql_query(query,conn)
    if len(df) == 0:
        print(f"Error:Project ID mistake.")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Error:Project ID mistake."
        )
    else:
        div = df.iloc[0,0]
        process = df.iloc[0,1]

    asyncio.create_task(get_device_status())

async def get_device_status():
    global df_device_status
    while True:
        df_device_status = device_status(div, process)
        await asyncio.sleep(300)  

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