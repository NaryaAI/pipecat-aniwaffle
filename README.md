# Aniwaffle for Pipecat

[Aniwaffle](https://aniwaffle.com) text-to-speech for [Pipecat](https://pipecat.ai),
maintained by the Aniwaffle team.

This community integration provides `AniwaffleTTSService`, which streams speech
from Aniwaffle's Waffle models over WebSocket. Waffle voices are expressive anime
voices that you direct with inline tags such as `<happy>…</happy>`,
`<whispering>…</whispering>` and `[laughing]`. Waffle Stereo also places the
voice in the stereo field. See the [Aniwaffle documentation](https://aniwaffle.com/docs)
for voices, models and tags.

## Installation

Requires Python 3.11 or later and Pipecat 1.18 or later (below 2.0).
Tested with Pipecat 1.18.0.

```bash
uv add pipecat-aniwaffle
```

## Usage

Create an API key under [API keys](https://aniwaffle.com/app/keys) in Aniwaffle
Studio and set `ANIWAFFLE_API_KEY` in your environment.

```python
import os

from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.worker import PipelineParams, PipelineWorker
from pipecat_aniwaffle import AniwaffleTTSService

tts = AniwaffleTTSService(
    api_key=os.environ["ANIWAFFLE_API_KEY"],
    settings=AniwaffleTTSService.Settings(voice="YOUR_VOICE_ID"),
)

# Add Aniwaffle to an existing voice pipeline.
pipeline = Pipeline(
    [
        transport.input(),
        stt,
        user_aggregator,
        llm,
        tts,
        transport.output(),
        assistant_aggregator,
    ]
)
worker = PipelineWorker(pipeline, params=PipelineParams(audio_out_sample_rate=48000))
```

`transport`, `stt`, `llm` and the context aggregators are the other components
of your application. A complete runnable example is provided below.

Each assistant reply is one streaming request. Its connection opens when the
reply starts, while the LLM writes the first sentence. Pipecat sends the reply
to Aniwaffle a sentence at a time, and Aniwaffle starts speaking each sentence
as soon as it arrives. When the user interrupts, the reply's request is dropped.

## Configuration

Pass voice and model overrides with `settings=AniwaffleTTSService.Settings(...)`:

| Setting | Default | Description |
| --- | --- | --- |
| `voice` | `builtin_voice_051` | Maki, a built-in voice. Use a voice ID from `GET /v1/voices`. |
| `model` | `waffle:0.1-preview` | Waffle Mono. A model ID from `GET /v1/models`. |
| `language` | `None` | Guides Pipecat's sentence splitting; it is not sent to Aniwaffle. |

| Model | Channels | Notes |
| --- | --- | --- |
| `waffle:0.1-preview` | 1 | Waffle Mono, the full single-channel model. |
| `waffle:0.1-flash-preview` | 1 | Waffle Mono Flash, the fastest to start speaking. |
| `waffle:0.1-stereo-preview` | 2 | Waffle Stereo, with position tags. |

Built-in voices list their `commercial_use` in `GET /v1/voices`; only voices
marked `allowed` may be used commercially.

Voice and model changes can be sent during a session with
`TTSUpdateSettingsFrame`. They apply from the next reply.

| Constructor argument | Default | Description |
| --- | --- | --- |
| `api_key` | required | Your Aniwaffle API key. |
| `base_url` | `wss://aniwaffle.com` | `https://` URLs work too. `https://jp.aniwaffle.com` serves Waffle Mono Flash in Japan; check `GET /v1/models` on the host you call. |

The service always aggregates text into sentences, since Aniwaffle generates a
sentence once it has all of it.

### Sample rate

Audio is 16-bit PCM. The service requests the pipeline's output sample rate
when it is 24000, 44100 or 48000 Hz, and 48000 Hz otherwise, which Pipecat
resamples. Set `audio_out_sample_rate=48000` for the best quality.

### Stereo

With `waffle:0.1-stereo-preview` the service produces two-channel frames.
Set the pipeline's `audio_out_sample_rate` to 24000, 44100 or 48000 and the
transport's `audio_out_channels=2`, and use a transport that plays stereo.

### Text limits

All text in one request counts toward Aniwaffle's per-request limit, tags
included: 500 characters by default during early access, or 20,000 after the
workspace's first successful top-up. Keep replies within it.

## Tags

Write tags in the text the LLM generates, for example by describing them in
your system prompt:

```text
<happy>So good to see you!</happy> [laughing] <happy><whispering>I have a secret.</whispering></happy>
```

| Type | Syntax | Tags |
| --- | --- | --- |
| Emotion | `<tag>…</tag>` | `happy`, `sad`, `angry`, `afraid`, `disgusted`, `surprised`, `embarrassed` |
| Delivery | `<tag>…</tag>` | `whispering`, `shouting` |
| Human sound | `[tag]` | `sighing`, `gasping`, `sniffing`, `laughing`, `groaning`, `crying`, `coughing` |
| Position | `<tag>…</tag>` | `center`, `left:near`, `left:far`, `right:near`, `right:far` (Waffle Stereo only) |

Nest paired tags from outside to inside as position, emotion, delivery. See
[Emotion and sound tags](https://aniwaffle.com/docs/emotion-tags) for the full syntax.

Pipecat never splits a sentence inside a paired tag, so a tag can span several
sentences. Aniwaffle rejects text with an unknown tag, an unclosed tag or tags
nested out of order, so the service cleans each sentence before sending it:

- If a sentence's paired tags are unclosed or nested out of order, they are
  removed and the words are still spoken.
- Bracket cues such as `[happy]` are removed from a sentence that also has
  paired tags.
- Other markup, such as `<b>` or `[smiles]`, is removed.
- Markdown emphasis, code and heading markers (`**`, `*`, `__`, backticks and a
  leading `#`) are removed, since they change the speech.
- A `[` or `<` that doesn't start a tag is escaped, so it is spoken as text.

`prepare_text(text, stereo=False)` applies the same cleaning, if you want to
check a prompt's output.

With Pipecat's expressive conversation (alpha) enabled, the service's
`AniwaffleExpressionAdapter` performs the universal expression tags as Waffle
tags.

## Run the example

The example uses Deepgram for speech recognition, OpenAI for generating replies
and Aniwaffle for speech output. It connects to your browser over WebRTC.

```bash
git clone https://github.com/NaryaAI/pipecat-aniwaffle.git
cd pipecat-aniwaffle
uv sync --extra examples
cp .env.example .env
```

Set `ANIWAFFLE_API_KEY`, `DEEPGRAM_API_KEY` and `OPENAI_API_KEY` in `.env`, then run:

```bash
uv run --extra examples python examples/foundational.py --transport webrtc
```

Open the address printed by the runner, enable microphone access and connect.
Speak while the assistant is talking to interrupt it. `ANIWAFFLE_VOICE_ID`
optionally overrides the example's voice.

## Development

```bash
uv sync
uv run pytest
uv run ruff check .
uv run ruff format --check .
uv build
```

Tests use a local fake of the streaming API and do not need an API key. Report
issues on the [integration repository](https://github.com/NaryaAI/pipecat-aniwaffle/issues).
