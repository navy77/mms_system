## docker command

docker build --no-cache -t mic/mqtt_kafka:1.0.0 .\
docker compose up -d

## workflow
```mermaid
flowchart TD
    A["start"] --> n1["load param from .env"]
    n1 --> n2["subscribe mqtt-topic"]
    n2 --> n3["add data to mqtt-msg<br>1.kafka-topic<br>2.kafka-partition"]
    n3 --> n4["convert mqtt-msg --&gt; kafka-msg"]
    n4 --> n5["storage kafka-msg to queue"]
    n5 --> n6["producer kafka-msg to kafka"]
```
