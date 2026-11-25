# Don't Forget demo (Racecar, RSpec, WebMock)

A Racecar consumer that reads suggestions from a Kafka topic and emails each one to the Emailer over HTTP. The Avro
messages carry their schema in the Confluent Schema Registry. The service tests run the consumer on a thread, with the
Emailer stubbed by WebMock.

## Run the tests

Docker must be running.

```bash
bundle install
bundle exec rspec
```
