require "avro_turf/messaging"
require "logger"
require "racecar"
require_relative "emailer_client"
require_relative "suggestion_email"

module DontForget
  # Reads suggestions from the topic with Racecar, and emails each one to the Emailer. Each message is Avro, with its
  # schema in the Confluent Schema Registry. The topic and the brokers come from the environment, so the same class runs
  # in production and in the service tests.
  class RacecarConsumer < Racecar::Consumer
    SCHEMAS_PATH = File.expand_path("../../schemas", __dir__).freeze

    subscribes_to ENV.fetch("SUGGESTIONS_TOPIC", "ORG_ctm_01m1j08sx96792d2tysabvyadp__COLON__SuppliedSuggestionsTopic"),
                  start_from_beginning: true
    self.group_id = "dont-forget-racecar"

    def process(message)
      suggestion = messaging.decode(message.value)
      EmailerClient.new(ENV.fetch("EMAILER_BASE_URL")).send_email(SuggestionEmail.for(suggestion))
    end

    private

    def messaging
      @messaging ||= AvroTurf::Messaging.new(registry_url: ENV.fetch("SCHEMA_REGISTRY_URL"), schemas_path: SCHEMAS_PATH,
                                             logger: Logger.new(nil))
    end
  end
end
