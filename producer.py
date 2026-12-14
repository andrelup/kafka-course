import json
import uuid

from confluent_kafka import Producer

producer_config = {
    'bootstrap.servers': 'localhost:9092'
}
producer = Producer(producer_config)

order = {
    "order_id": str(uuid.uuid4()),
    "user": "andre",
    "item": "pinneaple pizza",
    "quantity": 2
}
value = json.dumps(order).encode("utf-8")

def delivery_report(err, msg):
    if err is not None:
        print('Message delivery failed: {}'.format(err))
    else:
        print('Message delivered {}'.format(msg.value().decode('utf-8')))
        print(f"Message delivered to {format(msg.topic())} : partition {msg.partition()}, offset({msg.offset()})")


producer.produce(
    topic="orders",
    value=value,
    callback= delivery_report
)

producer.flush()
