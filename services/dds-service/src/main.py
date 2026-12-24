
from kafka_consumer import create_consumer
from kafka_producer import create_producer
from message_processor import process_message


def main():
    consumer = create_consumer()
    producer = create_producer()

    print("DDS service started")

    try:
        while True:
            message = consumer.poll(1.0)

            if message is None:
                continue

            if message.error():
                print(f"Kafka error: {message.error()}")
                continue

            try:
                process_message(message, producer)

                consumer.commit(message=message, asynchronous=False)

                print(
                    f"COMMITTED | topic={message.topic()} "
                    f"partition={message.partition()} "
                    f"offset={message.offset()} "
                    f"key={message.key()}"
                )

            except Exception as error:
                print(
                    f"FAILED | topic={message.topic()} "
                    f"partition={message.partition()} "
                    f"offset={message.offset()} "
                    f"error={error}"
                )

    finally:
        consumer.close()
        producer.flush()


if __name__ == "__main__":
    main()
