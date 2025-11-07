from fastapi import FastAPI
from fastapi.responses import StreamingResponse
from aiokafka import AIOKafkaConsumer
import json, os
import dotenv
import uuid
from fastapi.middleware.cors import CORSMiddleware

dotenv.load_dotenv()
app = FastAPI()

kafka_topic = os.environ["KAFKA_TOPIC"].split(",")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

async def kafka_stream(topic_name: str):
    consumer = AIOKafkaConsumer(
        topic_name,
        bootstrap_servers= os.environ["KAFKA_SERVER"],
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        group_id=f"group-{topic_name}-{uuid.uuid4()}",
        auto_offset_reset="latest",
        enable_auto_commit=True,

    )
    await consumer.start()
    try:
        async for msg in consumer:
            try:
                yield f"data: {json.dumps(msg.value)}\n\n"
            except Exception as e:
                yield f"data: {json.dumps({'error': str(e)})}\n"
    finally:
        await consumer.stop()


for name in kafka_topic:
    route_path = f"/stream_data/{name}"

    async def endpoint(name=name):
        return StreamingResponse(
            kafka_stream(name),
            media_type="text/event-stream"
        )

    app.get(route_path)(endpoint)
