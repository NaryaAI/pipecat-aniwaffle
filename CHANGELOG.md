# Changelog

## Unreleased

- Take `waffle:1.0-asmr`, Waffle ASMR 1.0. The earlier ID `waffle:0.1-stereo-preview` keeps working.
- Identify the Pipecat integration and its version on official Aniwaffle connections.

- License the package under BSD-2-Clause.
- Install from the public GitHub repository with uv or pip, without a source checkout.
- Run the browser example at 24 kHz and document the optional Japanese STT setting.
- Ask the example's LLM to tag one sentence at a time. It often tagged whole replies
  and left tags open, so the emotion was dropped and speech could start later.
- Preserve literal bracketed text, including times and place names.
- Send every Waffle tag to Aniwaffle, including the ones that need a workspace setting.
  The API decides whether a key may use them; the service no longer removes them.
- Reject malformed PCM, unexpected formats, channels, sequence numbers and contexts.
- Report truncated replies and release idle or interrupted WebSockets.
- Check the integration with Pipecat 1.18.0 and 1.19.0 over local WebSockets.

## 0.1.0

- First release: `AniwaffleTTSService`, streaming Waffle speech over WebSocket
  with one request per reply, interruption handling, metrics and runtime
  settings updates. A reply's connection opens while the LLM writes its first
  sentence.
- Paired tags are kept in one sentence, and each sentence is cleaned before it
  is sent so that malformed or unknown markup doesn't silence it. Markdown
  emphasis, code and heading markers are removed.
- Waffle Stereo (now Waffle ASMR) produces two-channel frames.
- `AniwaffleExpressionAdapter` for Pipecat's expressive conversation (alpha).
- Tested with Pipecat 1.18.0.
