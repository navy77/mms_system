from confluent_kafka import Consumer
c = Consumer({
    'bootstrap.servers': '192.168.0.191:29092,191.168.0.191:39092,192.168.0.191:49092',
    'group.id': 'mygroup1',
    'auto.offset.reset': 'latest',
})

try:
    metadata = c.list_topics(timeout=10.0)
    print(len(metadata.brokers))
    print("Cluster metadata:", metadata.brokers)
    if len(metadata.brokers) == 0:
        raise Exception("No brokers found in metadata")
except Exception as e:
    print("Failed to retrieve metadata:", e)
    c.close()
    exit(1)

c.subscribe(['k_datamicdemo1'])
	

while True:
    msg = c.poll(1.0)
    if msg is None:
        continue
    if msg.error():
        print("Consumer error: {}".format(msg.error()))
        continue
    print('Received message: {}'.format(msg.value().decode('utf-8')))

