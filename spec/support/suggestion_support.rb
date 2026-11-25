require "avro_turf/messaging"
require "kafka"
require "logger"
require "securerandom"
require "webmock"
require "racecar"
require_relative "kafka_stack"

# The topic must be set before the consumer class loads, since Racecar subscribes to it when the class is defined.
ENV["SUGGESTIONS_TOPIC"] ||= "SuppliedSuggestionsTopic-#{SecureRandom.hex(4)}"
require_relative "../../lib/dont_forget/racecar_consumer"

# The Kafka stack and the Emailer stub for the Don't Forget tests, and the Racecar consumer that runs on a thread.
module SuggestionSupport
  EMAILER_URL = "http://emailer:8080".freeze
  EMAILER_PATH = "/Emailer/email".freeze
  SCHEMAS_PATH = File.expand_path("../../schemas", __dir__).freeze
  TOPIC = ENV.fetch("SUGGESTIONS_TOPIC")

  class << self
    attr_reader :stack, :emails

    def start
      WebMock.enable!
      WebMock.disable_net_connect!(allow_localhost: true)
      @stack = KafkaStack::Stack.start
      @kafka = Kafka.new(seed_brokers: [@stack.bootstrap_servers], client_id: "suggestion-writer", logger: Logger.new(nil))
      @kafka.create_topic(TOPIC, num_partitions: 1, replication_factor: 1)
      ENV["EMAILER_BASE_URL"] = EMAILER_URL
      ENV["SCHEMA_REGISTRY_URL"] = @stack.schema_registry_url
    end

    def stop
      stop_consumer
    ensure
      @kafka&.close
      @stack&.stop
      @stack = nil
    end

    # Runs the Racecar consumer on a thread. The Emailer is a WebMock stub, registered for each example, since WebMock
    # is reset between examples. Each email it is sent goes on a queue, for the example to check.
    def start_consumer
      @emails = Queue.new
      WebMock.stub_request(:post, "#{EMAILER_URL}#{EMAILER_PATH}").to_return do |request|
        @emails << JSON.parse(request.body)
        { status: 204 }
      end

      config = Racecar::Config.new
      config.load_consumer_class(DontForget::RacecarConsumer)
      config.brokers = [@stack.bootstrap_servers]
      @runner = Racecar::Runner.new(DontForget::RacecarConsumer.new, config: config, logger: Logger.new(nil))
      @consumer_thread = Thread.new { @runner.run }
    end

    # Stops the consumer, as a deployment does, and waits for it to finish the message it is on.
    def stop_consumer
      return unless @runner

      @runner.stop
      @consumer_thread&.join(30)
      @runner = nil
      @consumer_thread = nil
    end

    # Writes a suggestion to the topic, encoded with its Avro schema.
    def publish_suggestion(message)
      encoder = AvroTurf::Messaging.new(registry_url: @stack.schema_registry_url, schemas_path: SCHEMAS_PATH,
                                        logger: Logger.new(nil))
      value = encoder.encode(message, schema_name: "DontForgetMessage", namespace: "com.deployagram.demo.quarkus.avro",
                             subject: "#{TOPIC}-value")
      @kafka.deliver_message(value, topic: TOPIC)
    end
  end
end
