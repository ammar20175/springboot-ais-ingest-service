### Create Kafka topic:

./kafka-topics.sh --create --topic ais_position_v1 --bootstrap-server localhost:9092
./kafka-topics.sh --create --topic ais_static_v1 --bootstrap-server localhost:9092

List Kafka topics:

./kafka-topics.sh --list --bootstrap-server localhost:9092

Get Topic details, partition counts etc.
./kafka-topics.sh --describe --bootstrap-server localhost:9092 --topic ais_position_v1
./kafka-topics.sh --describe --bootstrap-server localhost:9092 --topic ais_static_v1

Alter the topic, change partition:
./kafka-topics.sh --alter --bootstrap-server localhost:9092 --topic ais_position_v1 --partitions 6
./kafka-topics.sh --alter --bootstrap-server localhost:9092 --topic ais_static_v1 --partitions 3

Publish a message to Kafka topic

./kafka-console-producer.sh --bootstrap-server localhost:9092 --topic ais_position_v1
./kafka-console-producer.sh --bootstrap-server localhost:9092 --topic ais_static_v1

Check messages in a topic
./kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic ais_position_v1 --from-beginning
./kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic ais_static_v1 --from-beginning
