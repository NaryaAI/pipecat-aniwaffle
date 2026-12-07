# Changelog

## 0.1.0

- First release: `AniwaffleTTSService`, streaming Waffle speech over WebSocket
  with one request per reply, interruption handling, metrics and runtime
  settings updates. A reply's connection opens while the LLM writes its first
  sentence.
- Paired tags are kept in one sentence, and each sentence is cleaned before it
  is sent so that malformed or unknown markup doesn't silence it. Markdown
  emphasis, code and heading markers are removed.
- Waffle Stereo produces two-channel frames.
- `AniwaffleExpressionAdapter` for Pipecat's expressive conversation (alpha).
- Tested with Pipecat 1.18.0.
