import asyncio
import json
import os
import warnings
from datetime import datetime, timedelta
import dotenv
from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
from aiokafka import AIOKafkaConsumer
import pytz
from database import conn_postgres, client


warnings.filterwarnings('ignore')
dotenv.load_dotenv()

app = FastAPI()

# allow COR
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

KAFKA_BOOTSTRAP = os.getenv("KAFKA_SERVER")
project_id = os.getenv("PROJECT_ID")

div = None
process = None
all_mc_numbers = set()
cached_device_status = {}

topic_streams = {}
streams_lock = asyncio.Lock()


def format_sse_message(data: list) -> str:
    return f"data: {json.dumps(data)}\n\n"

async def kafka_consume_msg(topic: str):
    global cached_device_status, all_mc_numbers
    
    consumer = AIOKafkaConsumer(
        topic,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id=f'fastapi-sse-group-{topic}',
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
                    cleaned_batch = clean_status(output_batch)
                    sse_msg = format_sse_message(cleaned_batch)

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
async def get_device_status():
    global cached_device_status, div, process, all_mc_numbers
    while True:
        try:
            cursor = conn_postgres.cursor()
            cursor.execute(f"SELECT mc_no FROM machine_tb WHERE project_id = '{project_id}'")
            all_mc_numbers = {row[0] for row in cursor.fetchall()}
            cursor.close()

            # clickhouse
            query = f"SELECT topic, ts, broker FROM (SELECT topic, ts, broker, row_number() OVER (PARTITION BY topic ORDER BY ts DESC) AS rn FROM iot_db.mqtt{div}{process}) WHERE rn = 1"
            result = client.query(query)

            mqtt_latest = {}
            for row in result.result_rows:
                topic_str = row[0]
                ts_val = row[1]
                broker_val = row[2]

                try:
                    mc_no = topic_str.split("/")[3]
                    mqtt_latest[mc_no] = {"ts": ts_val, "broker": broker_val}
                except IndexError:
                    continue

            new_status_map = {}
            now_bangkok = datetime.now(pytz.timezone("Asia/Bangkok"))
            for mc_no in all_mc_numbers:
                if mc_no in mqtt_latest:
                    mqtt_info = mqtt_latest[mc_no]
                    ts = mqtt_info["ts"]
                    broker = mqtt_info["broker"]
                    
                    # จัดการแปลงเวลาและเปรียบเทียบความห่าง (Diff)
                    if isinstance(ts, str):
                        ts = datetime.strptime(ts.split(".")[0], '%Y-%m-%d %H:%M:%S')
                    if ts.tzinfo is None:
                        ts = pytz.timezone("Asia/Bangkok").localize(ts)
                        
                    # เช็กว่าข้อมูลเก่าเกิน 6 นาทีไหม
                    is_within_6_min = (now_bangkok - ts) <= timedelta(minutes=6)
                    
                    if broker == 1 and is_within_6_min:
                        new_status_map[mc_no] = 1 # ปกติ
                    else:
                        new_status_map[mc_no] = 0 # ออฟไลน์
                else:
                    new_status_map[mc_no] = 0 # ไม่มีข้อมูลในระบบเลย   

            cached_device_status = new_status_map
        except Exception as e:
            print(f"❌ Error updating device status: {e}")  

        await asyncio.sleep(300) 

def clean_status(output_batch: list) -> list:
    global cached_device_status
    cleaned_data = []
    
    for msg in output_batch:
        topic_str = msg.get('topic', '-')
        ts_str = msg.get('ts', 0)
        status_val = msg.get('status', 'no-data')
        
        try:
            mc_no = topic_str.split("/")[3] if topic_str != '-' else '-'
        except IndexError:
            mc_no = '-'
        
        device_on = cached_device_status.get(mc_no, 0)
        
        final_status = status_val if device_on == 1 else 'error'
        if final_status == 0:
            final_status = 'no-data'
            
        if isinstance(ts_str, str) and "T" not in ts_str:
            try:
                ts_str = ts_str.replace(" ", "T")
            except:
                pass

        cleaned_data.append([
            ts_str,
            mc_no,
            topic_str,
            final_status
        ])
        
    return cleaned_data

@app.on_event("startup")
async def startup():
    global div, process
    if not project_id:
        print("Error: PROJECT_ID environment variable is missing.")
        return
    try:
        cursor = conn_postgres.cursor()
        query = f"SELECT div_name, process FROM project_tb WHERE project_id = '{project_id}'"
        cursor.execute(query)
        row = cursor.fetchone()
        cursor.close()

        if row is None:
            print("Error: Project ID mistake.")
            raise RuntimeError("Initial Project ID lookup failed.")

        div = row[0]
        process = row[1]
        print(f"Found Project Config (Pure Python): div={div}, process={process}")
        
        asyncio.create_task(get_device_status())
        
    except Exception as e:
        print(f"Database error during startup: {e}")
        raise RuntimeError(f"Startup failed due to DB error: {e}")

@app.get("/stream/{topic}")
async def stream_events(topic: str, request: Request):
    global topic_streams
    
    async with streams_lock:
        if topic not in topic_streams:
            topic_streams[topic] = set()
            asyncio.create_task(kafka_consume_msg(topic))
            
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
