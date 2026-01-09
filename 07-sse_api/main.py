# from fastapi import FastAPI
# from sse_starlette.sse import EventSourceResponse
# from aiokafka import AIOKafkaConsumer
# import json, os ,uuid
# import dotenv
# from fastapi.middleware.cors import CORSMiddleware
# import pandas as pd 
# from datetime import datetime
# from database import client,conn_postgres
# import pytz
# import warnings
# import asyncio
# from queue import Queue
# warnings.filterwarnings('ignore')

# dotenv.load_dotenv()

# # global variables
# kafka_topic = os.environ["KAFKA_TOPIC"].split(",")
# project_id = ""
# div = ""
# process = ""
# df_device = []

# # set queue
# topic_queues: dict[str, asyncio.Queue] = {}
# topic_clients: dict[str, set[asyncio.Queue]] = {}
# queues: dict[str, asyncio.Queue] = {
#     name: asyncio.Queue(maxsize=1000)
#     for name in kafka_topic
# }

# app = FastAPI()

# # set CORS
# app.add_middleware(
#     CORSMiddleware,
#     allow_origins=["*"],
#     allow_credentials=True,
#     allow_methods=["*"],
#     allow_headers=["*"],
# )

# # kafka consumer
# async def kafka_consumer(topic_name: str):
#     consumer = AIOKafkaConsumer(
#         topic_name,
#         bootstrap_servers= os.environ["KAFKA_SERVER"],
#         value_deserializer=lambda m: json.loads(m.decode("utf-8")),
#         group_id=f"group-sse-{topic_name}-{datetime.now()}-{uuid.uuid4()}",
#         auto_offset_reset="latest",
#         enable_auto_commit=False,
#         heartbeat_interval_ms=3000,
#         session_timeout_ms=30000,
#         max_poll_interval_ms=300000,
#     )
#     await consumer.start()
#     try:
#         async for msg in consumer:
#             print(msg.value)
#             for client_q in topic_clients.get(topic_name, []):
#                 # send msg to queue
#                 await client_q.put_nowait(msg.value)
#             await consumer.commit()
#     finally:
#         await consumer.stop()

# # create endpoint for each topic
# for name in kafka_topic:
#     topic_clients[name] = set()

#     @app.get(f"/stream_data/{name}")
#     async def sse_endpoint(name=name):

#         client_queue = asyncio.Queue()
#         topic_clients[name].add(client_queue)

#         async def event_generator():
#             try:
#                 while True:
#                     # get data from queue
#                     data = await client_queue.get()
#                     df = pd.DataFrame([data])
#                     topic = df['topic'].iloc[0].split("/")[0]
#                     if topic in ['status','alarm']:
#                         df = clean_status(df)
#                     json_data = df.to_json(orient="records")
#                     yield {"data": json_data}
#             except asyncio.CancelledError:
#                 pass
#             finally:
#                 topic_clients[name].remove(client_queue)

#         return EventSourceResponse(event_generator())

# @app.on_event("startup")
# async def startup_program():
#     # get div & process 
#     global div,process
#     project_id = os.environ["PROJECT_ID"]
#     query= f"SELECT div_name,process FROM project_tb WHERE project_id = '{project_id}'"
#     conn = conn_postgres
#     df = pd.read_sql_query(query,conn)
#     div = df.iloc[0,0]
#     process = df.iloc[0,1]

#     # get mc_no from database
#     asyncio.create_task(get_deice_status())
#     # start consumer data each topic
#     for name in kafka_topic:
#         asyncio.create_task(kafka_consumer(name))

# # clean data status & alarm
# def clean_status(df):
#     try:
#         df = df.copy()
#         df['mc_no'] = df['topic'].str.split("/").str[3]
#         df = pd.merge(df,df_device,on='mc_no',how='left')
#         # df = df.fillna(0)
#         df['status'] = df.apply(lambda row: row['status'] if row['device_status'] == 1 else 'error', axis=1)
#         df = df.fillna(0)
#         df = df[['ts','mc_no','topic', 'status']]
#         df['ts'] = pd.to_datetime(df['ts'], errors='coerce')
#         df['ts'] = df['ts'].dt.strftime('%Y-%m-%dT%H:%M:%S')
        
#         df['status'] = df.apply(lambda row: row['status'] if row['status'] != 0 else 'no-data', axis=1)
#         df['topic'] = df.apply(lambda row: row['topic'] if row['topic'] != 0 else '-', axis=1)
#         return df

#     except Exception as e:
#         raise print(f"Cannot calculate {e}")

# # get mc_no from database every 1 hour
# async def get_deice_status():
#     global df_device
#     while True:
#         df_device = device_status(div,process) 
#         await asyncio.sleep(3600)  

# def device_status(div,process):
#     try:
#         query = f"SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY topic ORDER BY ts DESC)AS rn FROM iot_db.mqtt{div}{process}) WHERE rn = 1"
#         result = client.query(query)
#         column_names = result.column_names
#         rows = result.result_rows
#         mqtt = [dict(zip(column_names, row)) for row in rows]
#         df_mqtt = pd.DataFrame(mqtt)
#         df_mqtt['mc_no'] = df_mqtt['topic'].str.split("/").str[3]
#         df_mqtt = df_mqtt[['ts','mc_no','topic','broker']]

#         # find all mc from database
#         conn = conn_postgres
#         query_project_id = f"SELECT project_id FROM project_tb WHERE process = '{process}'"
#         project_id = pd.read_sql_query(query_project_id,conn).iloc[0,0]
#         query_mc_no = f"SELECT mc_no FROM machine_tb WHERE project_id = '{project_id}'"
#         df_mc_all = pd.read_sql_query(query_mc_no,conn)

#         df = pd.merge(df_mc_all,df_mqtt,on='mc_no', how='left')
#         df = df.fillna(0)

#         current_time = datetime.now(pytz.timezone("Asia/Bangkok")).strftime('%Y-%m-%d %H:%M:%S')
#         df["current_time"] = current_time
#         df['current_time'] = pd.to_datetime(df['current_time'])
#         df['ts'] = pd.to_datetime(df['ts'])
#         df['ts'] = df['ts'].dt.tz_localize(None)
        
#         df['diff'] = df["current_time"] - df["ts"]
#         df['diff'] = df['diff'].fillna(pd.Timedelta(-1))
#         df['judge'] = df['diff'].apply(lambda x: 0 if x > pd.Timedelta(minutes=6) else 1)
#         df['device_status'] = df.apply(lambda row: 1 if (row['broker'] == 1) & (row['judge']==1) else 0,axis=1)
#         df = df[['mc_no','device_status']]
#         return df
#     except Exception as e:
#         raise print(f"Cannot get device status {e}")


from fastapi import FastAPI
from sse_starlette.sse import EventSourceResponse
from aiokafka import AIOKafkaConsumer
import json, os ,uuid
import dotenv
from fastapi.middleware.cors import CORSMiddleware
import pandas as pd 
from datetime import datetime
from database import client,conn_postgres
import pytz
import warnings
import asyncio,time
from queue import Queue
warnings.filterwarnings('ignore')

dotenv.load_dotenv()

# global variables
kafka_topic = os.environ["KAFKA_TOPIC"].split(",")
project_id = ""
div = ""
process = ""
df_device = []
device_status_map = {}

topic_queues: dict[str, asyncio.Queue] = {
    name: asyncio.Queue(maxsize=1000)
    for name in kafka_topic
}
app = FastAPI()

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

async def kafka_consumer(topic_name: str):
    consumer = AIOKafkaConsumer(
        topic_name,
        bootstrap_servers=os.environ["KAFKA_SERVER"],
        value_deserializer=lambda m: json.loads(m.decode()),
        group_id=f"group-sse-{topic_name}-{datetime.now()}-{uuid.uuid4()}",
        auto_offset_reset="latest",
        enable_auto_commit=False,
    )

    await consumer.start()
    try:
        async for msg in consumer:
            try:
                topic_queues[topic_name].put_nowait(msg.value)
            except asyncio.QueueFull:
                pass  # drop ได้ (realtime)

            await consumer.commit()
    finally:
        await consumer.stop()
    

@app.get("/stream_data/{topic}")
async def sse_endpoint(topic: str):

    if topic not in topic_queues:
        return {"error": "invalid topic"}

    async def event_generator():
        q = topic_queues[topic]
        buffer = []
        last_flush = time.monotonic()

        try:
            while True:
                try:
                    msg = await asyncio.wait_for(q.get(), timeout=0.1)
                    buffer.append(msg)
                except asyncio.TimeoutError:
                    pass

                now = time.monotonic()
                if buffer and (now - last_flush >= 1 or len(buffer) >= 500):
                    yield {
                        "data": json.dumps(buffer)
                    }
                    buffer.clear()
                    last_flush = now

        except asyncio.CancelledError:
            pass

    return EventSourceResponse(event_generator())

# clean data status & alarm
def clean_status(msg:dict) -> dict:
    topic = msg.get("topic","")
    parts = topic.split("/")
    mc_no = parts[3] if len(parts) > 3 else "-"

    device_status = device_status_map.get(mc_no, 0)

    status = msg.get("status", 0)
    if device_status != 1:
        status = "error"
    elif status == 0:
        status = "no-data"
    ts = msg.get("ts")
    try:
        ts = (
            datetime.fromisoformat(ts)
            .strftime("%Y-%m-%dT%H:%M:%S")
            if ts else None
        )
    except Exception:
        ts = None
    return {
        "ts": ts,
        "mc_no": mc_no,
        "topic": topic if topic else "-",
        "status": status,
    }

@app.on_event("startup")
async def startup_program():
    # get div & process 
    global div,process
    project_id = os.environ["PROJECT_ID"]
    query= f"SELECT div_name,process FROM project_tb WHERE project_id = '{project_id}'"
    conn = conn_postgres
    df = pd.read_sql_query(query,conn)
    div = df.iloc[0,0]
    process = df.iloc[0,1]

    # get mc_no from database
    asyncio.create_task(get_deice_status())
    # start consumer data each topic
    for name in kafka_topic:
        asyncio.create_task(kafka_consumer(name))

# get mc_no from database every 1 hour
async def get_deice_status():
    global device_status_map
    while True:
        device_status_map = device_status(div, process)
        await asyncio.sleep(3600)  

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