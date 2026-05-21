import asyncio
import json
import os
import warnings
from datetime import datetime
import dotenv
from fastapi import FastAPI, Request, HTTPException, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
from aiokafka import AIOKafkaConsumer
import pandas as pd
import pytz
from database import conn_postgres, client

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

div = None
process = None
df_device_status = pd.DataFrame()

topic_streams = {}
streams_lock = asyncio.Lock()


def format_sse_message(data: list) -> str:
    return f"data: {json.dumps(data)}\n\n"

async def global_kafka_worker(topic: str):
    global df_device_status
    
    consumer = AIOKafkaConsumer(
        topic,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id=f'fastapi-sse-group-{topic}', # แยก Group ตาม Topic
        value_deserializer=lambda v: json.loads(v.decode('utf-8')),
        auto_offset_reset='latest'
    )
    
    await consumer.start()
    print(f"Started  Consumer for Topic: {topic}")
    
    try:
        while True:
            latest_data_map = {}
            end_time = asyncio.get_event_loop().time() + 5.0
            
            # working every 5 sec
            while asyncio.get_event_loop().time() < end_time:
                remaining_time = end_time - asyncio.get_event_loop().time()
                if remaining_time <= 0:
                    break
                try:
                    msg = await asyncio.wait_for(consumer.getone(), timeout=max(0.1, remaining_time))
                    msg_value = msg.value
                    cache_key = msg_value.get("topic")
                    if cache_key:
                        latest_data_map[cache_key] = msg_value
                except asyncio.TimeoutError:
                    continue

            # after 5 sec
            if latest_data_map:
                output_batch = list(latest_data_map.values())
                
                if topic[2] == 'd':
                    sse_msg = format_sse_message(output_batch)
                else:
                    loop = asyncio.get_running_loop()
                    current_status_df = df_device_status.copy()
                    output_batch = await loop.run_in_executor(
                        None, 
                        clean_status_sync, 
                        output_batch, 
                        current_status_df
                    )
                    sse_msg = format_sse_message(output_batch)
                
                # distribute data each request browser
                async with streams_lock:
                    if topic in topic_streams:
                        await asyncio.gather(
                            *[q.put(sse_msg) for q in topic_streams[topic]],
                            return_exceptions=True
                        )
            else:
                async with streams_lock:
                    if topic in topic_streams:
                        ping_msg = "data: {\"type\": \"ping\"}\n\n"
                        await asyncio.gather(
                            *[q.put(ping_msg) for q in topic_streams[topic]],
                            return_exceptions=True
                        )
    except Exception as e:
        print(f"Error in Kafka worker for {topic}: {e}")
    finally:
        await consumer.stop()
        async with streams_lock:
            if topic in topic_streams:
                del topic_streams[topic]
        print(f"Stopped Consumer for Topic: {topic}")


# update every 5 min
async def get_device_status_worker():
    global df_device_status, div, process
    loop = asyncio.get_running_loop()
    
    while True:
        try:
            df_new = await loop.run_in_executor(None, fetch_device_status_sync, div, process)
            if df_new is not None:
                df_device_status = df_new
                print(f" Device status cached successfully at {datetime.now()}")
        except Exception as e:
            print(f"❌ Error updating device status: {e}")
            
        await asyncio.sleep(300) 

@app.on_event("startup")
async def startup():
    global div, process
    project_id = os.getenv("PROJECT_ID")
    query = f"SELECT div_name, process FROM project_tb WHERE project_id = '{project_id}'"

    df = pd.read_sql_query(query, conn_postgres)
    if len(df) == 0:
        print("❌ Error: Project ID mistake.")
        raise RuntimeError("Initial Project ID lookup failed.")
    
    div = df.iloc[0, 0]
    process = df.iloc[0, 1]
    asyncio.create_task(get_device_status_worker())


@app.get("/stream/{topic}")
async def stream_events(topic: str, request: Request):
    global topic_streams
    
    async with streams_lock:
        if topic not in topic_streams:
            topic_streams[topic] = set()
            asyncio.create_task(global_kafka_worker(topic))
            
        client_queue = asyncio.Queue()
        topic_streams[topic].add(client_queue)

    async def event_generator():
        try:
            while True:
                if await request.is_disconnected():
                    break

                sse_data = await client_queue.get()
                yield sse_data
        finally:
            # disconnected
            async with streams_lock:
                if topic in topic_streams:
                    topic_streams[topic].discard(client_queue)
                    if not topic_streams[topic]:
                        del topic_streams[topic]
            print(f"Client disconnected from topic: {topic}")

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "Connection": "keep-alive"}
    )

--------------------------------------------------------------------

def fetch_device_status_sync(current_div, current_process):
    try:
        query = f"SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY topic ORDER BY ts DESC) AS rn FROM iot_db.mqtt{current_div}{current_process}) WHERE rn = 1"
        result = client.query(query)
        column_names = result.column_names
        rows = result.result_rows
        
        mqtt = [dict(zip(column_names, row)) for row in rows]
        df_mqtt = pd.DataFrame(mqtt)
        if df_mqtt.empty:
            return pd.DataFrame(columns=['mc_no', 'device_status'])
            
        df_mqtt['mc_no'] = df_mqtt['topic'].str.split("/").str[3]
        df_mqtt = df_mqtt[['ts', 'mc_no', 'topic', 'broker']]

        query_project_id = f"SELECT project_id FROM project_tb WHERE process = '{current_process}'"
        project_id = pd.read_sql_query(query_project_id, conn_postgres).iloc[0, 0]
        query_mc_no = f"SELECT mc_no FROM machine_tb WHERE project_id = '{project_id}'"
        df_mc_all = pd.read_sql_query(query_mc_no, conn_postgres)

        df = pd.merge(df_mc_all, df_mqtt, on='mc_no', how='left')
        df = df.fillna(0)

        current_time = datetime.now(pytz.timezone("Asia/Bangkok")).strftime('%Y-%m-%d %H:%M:%S')
        df["current_time"] = current_time
        df['current_time'] = pd.to_datetime(df['current_time'])
        df['ts'] = pd.to_datetime(df['ts'])
        df['ts'] = df['ts'].dt.tz_localize(None)

        df['diff'] = df["current_time"] - df["ts"]
        df['diff'] = df['diff'].fillna(pd.Timedelta(-1))
        df['judge'] = df['diff'].apply(lambda x: 0 if x > pd.Timedelta(minutes=6) else 1)
        df['device_status'] = df.apply(lambda row: 1 if (row['broker'] == 1) and (row['judge'] == 1) else 0, axis=1)
        
        return df[['mc_no', 'device_status']]
    except Exception as e:
        print(f"Error executing fetch_device_status_sync: {e}")
        return None


def clean_status_sync(output_batch, current_device_status):
    try:
        df = pd.DataFrame(output_batch)
        if df.empty:
            return []
            
        df['mc_no'] = df['topic'].str.split("/").str[3]
        df = pd.merge(df, current_device_status, on='mc_no', how='left')
        
        df['status'] = df.apply(lambda row: row['status'] if row['device_status'] == 1 else 'error', axis=1)
        df = df.fillna(0)
        df = df[['ts', 'mc_no', 'topic', 'status']]
        
        df['ts'] = pd.to_datetime(df['ts'], errors='coerce')
        df['ts'] = df['ts'].dt.strftime('%Y-%m-%dT%H:%M:%S')

        df['status'] = df.apply(lambda row: row['status'] if row['status'] != 0 else 'no-data', axis=1)
        df['topic'] = df.apply(lambda row: row['topic'] if row['topic'] != 0 else '-', axis=1)
        
        return df.values.tolist()
    except Exception as e:
        print(f"Error in clean_status_sync: {e}")
        return []