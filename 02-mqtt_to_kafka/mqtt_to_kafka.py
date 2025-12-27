from gmqtt import Client as MQTTClient
import os,asyncio,json,logging,pytz
import dotenv
from confluent_kafka import Producer
from queue import Queue
from threading import Thread
from datetime import datetime

class MqttToKafka:
    def __init__(self):
        dotenv.load_dotenv()
        self.client_id = "mqtt_subscriber111"
        self.client = MQTTClient(self.client_id)
        self.client.set_config({'reconnect_retries': 10, 'reconnect_delay': 10})
        self.client.on_connect = self.on_connect
        self.client.on_message = self.on_message
        self.client.on_disconnect = self.on_disconnect

        self.mqtt_broker = os.environ["MQTT_BROKER"]
        self.mqtt_port = int(os.environ["MQTT_PORT"])        
        self.partition_list = [os.environ["PARTITION_0"],os.environ["PARTITION_1"],os.environ["PARTITION_2"],os.environ["PARTITION_3"],os.environ["PARTITION_4"],
                               os.environ["PARTITION_5"],os.environ["PARTITION_6"],os.environ["PARTITION_7"],os.environ["PARTITION_8"],os.environ["PARTITION_9"]]
        
        
        self.kafka_server = os.environ["KAFKA_SERVER"]
        self.producer = Producer({
            'bootstrap.servers': self.kafka_server,
            'batch.size': 200000,
            'linger.ms': 5,
            'queue.buffering.max.messages':1000000,
            'queue.buffering.max.kbytes': 2097152,
            'debug': 'broker,topic,msg'
        },logger = logging.getLogger())

        self.queue = Queue(maxsize = 500000)

        Thread(target=self.kafka_producer, daemon=True).start()
  
        logging.basicConfig(
            filename='log/mqtt_to_kafka.log',
            filemode="a",
            level=logging.WARNING,
            format='%(asctime)s - %(levelname)s - %(message)s',
            force=True
        )

    async def connect(self):
        await self.client.connect(self.mqtt_broker,self.mqtt_port)

    async def subscribe(self, topic):
        self.client.subscribe(topic)

    def on_connect(self, client, flags, rc, properties):
        if rc == 0:
            logging.warning("Connected to MQTT Broker")
        else:
            logging.error(f"Connection failed with code {rc}")
            print(f"Connection failed with code {rc}")

    def on_message(self, client, topic, payload, qos, properties):
        try:
            topic = topic
            data = payload
            self.queue.put_nowait((data,topic))
        except Exception as e:
            logging.error(f"Error on_message: {e}")


    def on_disconnect(self, client, packet, exc=None):
        logging.error('Disconnected from MQTT Broker')
        print('Disconnected from MQTT Broker')

    async def start(self):
        await self.connect()
        await self.subscribe('data/#')
        await self.subscribe('status/#')
        await self.subscribe('alarm/#')
        await self.subscribe('mqtt/#')
        await asyncio.Event().wait()

    def kafka_producer(self):
        while True:
            data, topic = self.queue.get()
            try:
                msg_topic_type_sp = topic.split("/")
                if len(msg_topic_type_sp) == 4:
                    msg_topic_type = msg_topic_type_sp[0] + msg_topic_type_sp[1] + msg_topic_type_sp[2]
                    k_topic = f'k_{msg_topic_type}'
                    # decode payload
                    try:
                        k_msg_payload = json.loads(data.decode())
                    except Exception as e:
                        logging.error(f"Cannot decode payload from topic: {topic} - Error: {e}")
                        continue
                    
                    current_time = datetime.now(pytz.timezone("Asia/Bangkok")).strftime("%Y-%m-%d %H:%M:%S")
                    k_msg = {"topic": str(topic),"ts": current_time, **k_msg_payload}
                    k_process = msg_topic_type_sp[2]
                    message = json.dumps(k_msg).encode('utf-8')

                    if k_process in self.partition_list:
                        k_partition = self.partition_list.index(k_process)
                        # produce message
                        self.producer.produce(topic=k_topic, key=k_topic, value=message, partition=k_partition)
                        self.producer.poll(0)
                    else:
                        logging.error(f"Partition not found for process: {k_process}")
                        continue
                else:
                    logging.error(f"Invalid topic format: {topic}")

            except Exception as e:
                logging.error(f"Error Kafka producer: {e}")
                

            finally:
                self.queue.task_done()

async def main():
    mqtt_client = MqttToKafka()
    await mqtt_client.start()

if __name__ == "__main__":
    asyncio.run(main())