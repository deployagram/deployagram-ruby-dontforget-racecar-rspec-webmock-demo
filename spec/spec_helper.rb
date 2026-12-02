require "dotenv"
require "rspec"
require "webmock"
require "deployagram/kafka"
require "deployagram/rspec"
require "deployagram/webmock"
require_relative "support/suggestion_support"

Dotenv.load(File.expand_path("../.env", __dir__))

RSpec.configure do |config|
  config.include SuggestionSupport

  # Deployagram first, so its suite environment exists when the Kafka stack and the consumer are started below.
  Deployagram::RSpec.install(config, proxy: false, logger_environment: Deployagram::Kafka::COLLECTOR_ENVIRONMENT)

  config.before(:suite) { SuggestionSupport.start }
  config.after(:suite) { SuggestionSupport.stop }
  config.before(:each) { WebMock.reset! }
  # A failed example must not leave its consumer running into the next one, which would share its group.
  config.after(:each) { SuggestionSupport.stop_consumer }
end
