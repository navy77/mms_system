from fastapi import FastAPI
from fastapi.responses import StreamingResponse
from aiokafka import AIOKafkaConsumer
import json, os
import dotenv
dotenv.load_dotenv()
app = FastAPI()

kafka_topic = os.environ["KAFKA_TOPIC"].split(",")


async def kafka_stream(topic_name: str):
    consumer = AIOKafkaConsumer(
        topic_name,
        bootstrap_servers= os.environ["KAFKA_SERVER"],
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        group_id=f"group-{topic_name}",
        auto_offset_reset="latest",
        enable_auto_commit=True,

    )
    await consumer.start()
    try:
        async for msg in consumer:
            try:

                yield f"{json.dumps(msg.value)}\n"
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
