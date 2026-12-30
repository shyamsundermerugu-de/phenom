import argparse
import json
import time

from kafka import KafkaProducer


def main():
    parser = argparse.ArgumentParser(description="Publish sample employee JSON to MSK/Kafka")
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--topic", default="employee")
    parser.add_argument("--invalid", action="store_true")
    parser.add_argument("--count", type=int, default=5)
    args = parser.parse_args()

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap_servers,
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        key_serializer=lambda key: str(key).encode("utf-8"),
    )

    for employee_id in range(1001, 1001 + args.count):
        if args.invalid:
            record = {
                "employee_id": "not-a-number",
                "name": "Invalid Employee",
                "department": "Engineering",
                "email": "invalid@example.com",
                "active": "maybe",
            }
        else:
            record = {
                "employee_id": employee_id,
                "name": f"Employee {employee_id}",
                "department": "Engineering",
                "email": f"employee{employee_id}@example.com",
                "active": True,
            }

        future = producer.send(
            args.topic,
            key=str(employee_id),
            value=record,
        )
        future.get(timeout=10)
        print(json.dumps(record))
        time.sleep(0.1)

    producer.flush()
    producer.close()


if __name__ == "__main__":
    main()
