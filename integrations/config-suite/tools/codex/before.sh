# The suite's: Codex calls our model, not OpenAI's (the page's lines are added after these).
mkdir -p "$HOME/.codex"
printf 'openai_base_url = "%s/v1"\n' "$FAKE_MODEL_URL" > "$HOME/.codex/config.toml"
export CODEX_API_KEY=sk-test
