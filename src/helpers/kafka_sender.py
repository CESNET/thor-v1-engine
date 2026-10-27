from kafka import KafkaProducer
import json


producer = KafkaProducer(bootstrap_servers='192.168.0.112:9092')

topic = "thor.enlist"
x = {
      "id": "evt_01J9A000000000000000000001",
      "type": "domain.enlist",
      "schema_version": 1,
      "correlation_id": "c_01J9A000000000000000000001",
      "domain": "suspicious-login.com",
      "occurred_at": "2026-10-01T11:00:00Z",
      "data": {
        "origin": "feed:ct_logs",
        "args": {}
      }
}

# Fire-and-forget: send() is async and returns before delivery
producer.send(topic, key=x["domain"].encode("utf-8"), value=json.dumps(x).encode("utf-8"))
producer.flush()