import json
from kafka import KafkaConsumer, KafkaProducer

class KafkaHandler:
    def __init__(self, broker: str):
        self.consumer = KafkaConsumer(
            'nexus.tool.requests',
            bootstrap_servers=[broker],
            auto_offset_reset='latest',
            group_id='nexus-worker-group',
            value_deserializer=lambda m: json.loads(m.decode('utf-8'))
        )
        
        self.producer = KafkaProducer(
            bootstrap_servers=[broker],
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8')
        )

    def consume(self):
        """Yields messages from the requests topic."""
        for message in self.consumer:
            yield message.value

    def publish_response(self, agent_id: str, payload: dict):
        """Publishes a tool result to the responses topic."""
        self.producer.send('nexus.tool.responses', value=payload, key=agent_id)
        self.producer.flush()