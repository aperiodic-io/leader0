# The suite's: Gemini CLI calls our model with an API key of ours, in a directory it trusts.
export GEMINI_API_KEY=test-key GOOGLE_GEMINI_BASE_URL="$FAKE_MODEL_URL" GEMINI_CLI_TRUST_WORKSPACE=true
mkdir -p "$HOME/.gemini"
echo '{"security":{"auth":{"selectedType":"gemini-api-key"}}}' > "$HOME/.gemini/settings.json"
