# Don't Forget demo (Racecar, RSpec, WebMock)

A Racecar consumer that reads suggestions from a Kafka topic and emails each one to the Emailer over HTTP. The Avro
messages carry their schema in the Confluent Schema Registry. The service tests run the consumer on a thread, with the
Emailer stubbed by WebMock, and record each consumed record with `Deployagram::Racecar`, the Racecar instrumenter.

## Run the application

Racecar runs the consumer with its own command:

```bash
bundle install
KAFKA_BROKERS=localhost:9092 SCHEMA_REGISTRY_URL=http://localhost:8081 EMAILER_BASE_URL=http://localhost:8080 \
  bundle exec racecar -r ./lib/dont_forget/racecar_consumer.rb DontForget::RacecarConsumer
```

## Run the tests

Docker must be running.

```bash
bundle install
bundle exec rspec
```

## License Files

You will need to obtain a license to be able to use Deployagram. This can be done through the deployagram.com site.
