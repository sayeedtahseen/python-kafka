# Kafka Listener in Python

A Kafka consumer script written in Python using the `confluent-kafka` library. Connects to Confluent Cloud and prints incoming messages to the console.

## Prerequisites

- Python 3.x
- A Confluent Cloud account with a cluster, topic, and API key

## Installation

```bash
pip install -r requirements.txt
```

## Configuration

Create a `.env` file in the project root (or copy the provided one) and fill in your Confluent Cloud credentials:

```env
KAFKA_BOOTSTRAP_SERVERS=your-cluster.region.confluent.cloud:9092
KAFKA_TOPIC=my-topic
KAFKA_GROUP_ID=my-consumer-group
KAFKA_SASL_USERNAME=your-api-key
KAFKA_SASL_PASSWORD=your-api-secret
```

| Variable | Where to find it |
|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | Cluster > Cluster Settings > Bootstrap server |
| `KAFKA_TOPIC` | Your topic name |
| `KAFKA_GROUP_ID` | Any name for your consumer group |
| `KAFKA_SASL_USERNAME` | API Keys > Key |
| `KAFKA_SASL_PASSWORD` | API Keys > Secret |

> **Note:** Never commit your `.env` file. Add it to `.gitignore`.

## Usage

```bash
python kafka_listener.py
```

The script will connect to your Confluent Cloud cluster, subscribe to the configured topic, and print each message's topic, partition, offset, key, and value.

## Output Example

```
Listening for messages on topic 'my-topic'...
Topic: my-topic | Partition: 0 | Offset: 42
Key:   my-key
Value: {"hello": "world"}
--------------------------------------------------
```

## Notes

- The consumer reads from the earliest offset if no previous offset exists for the group.
- Press `Ctrl+C` to stop the listener gracefully.
