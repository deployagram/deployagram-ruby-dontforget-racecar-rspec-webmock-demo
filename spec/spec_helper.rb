require "dotenv"
require "rspec"
require "webmock"
require_relative "support/suggestion_support"

Dotenv.load(File.expand_path("../.env", __dir__))

RSpec.configure do |config|
  config.before(:suite) { SuggestionSupport.start }
  config.after(:suite) { SuggestionSupport.stop }
  config.before(:each) { WebMock.reset! }
  # A failed example must not leave its consumer running into the next one, which would share its group.
  config.after(:each) { SuggestionSupport.stop_consumer }
end
