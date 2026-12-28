# Aniwaffle for Pipecat

[Aniwaffle](https://aniwaffle.com?utm_source=github&utm_medium=referral&utm_campaign=integration-pipecat-en) text-to-speech for [Pipecat](https://pipecat.ai),
maintained by the Aniwaffle team.

This community integration provides `AniwaffleTTSService`, which streams speech
from Aniwaffle's Waffle models over WebSocket. Waffle voices are expressive anime
voices that you direct with inline tags such as `<happy>…</happy>`,
`<whispering>…</whispering>` and `[laughing]`. Waffle Stereo also places the
voice in the stereo field. See the [Aniwaffle documentation](https://aniwaffle.com/docs?utm_source=github&utm_medium=referral&utm_campaign=integration-pipecat-en)
for voices, models and tags.

https://github.com/user-attachments/assets/cef7defe-5a9d-4392-a22d-7ea77fd0ff53

Turn the sound on: the player starts muted. The
[40-second demo](docs/interruption-demo.mp4) shows the
[example](#run-the-example) below, set to Japanese, in Pipecat's Playground over
SmallWebRTC with live Deepgram, OpenAI and Aniwaffle. A prerecorded caller on a
virtual microphone interrupts the bot. Each reply starts 2.1 to 2.3 s after the
caller stops speaking.

## Installation

Requires Python 3.11 or later and Pipecat 1.18 or later (below 2.0).
Tested with Pipecat 1.18.0 and 1.19.0 using a local WebSocket server.
The package is not on PyPI. Install it from the public repository with uv:

```bash
uv add "pipecat-aniwaffle @ git+https://github.com/NaryaAI/pipecat-aniwaffle"
```

Or with pip, in your application's virtual environment:

```bash
python -m pip install "pipecat-aniwaffle @ git+https://github.com/NaryaAI/pipecat-aniwaffle"
```

## Usage

Create an API key under [API keys](https://aniwaffle.com/app/keys?utm_source=github&utm_medium=referral&utm_campaign=integration-pipecat-en) in Aniwaffle
Studio and set `ANIWAFFLE_API_KEY` in your environment.

```python
import os

from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.worker import PipelineParams, PipelineWorker
from pipecat_aniwaffle import AniwaffleTTSService

tts = AniwaffleTTSService(
    api_key=os.environ["ANIWAFFLE_API_KEY"],
    settings=AniwaffleTTSService.Settings(voice="builtin_voice_051"),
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
worker = PipelineWorker(pipeline, params=PipelineParams(audio_out_sample_rate=24000))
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

Before commercial use, check both your [workspace plan](https://aniwaffle.com/pricing?utm_source=github&utm_medium=referral&utm_campaign=integration-pipecat-en)
and the [voice's commercial-use terms](https://aniwaffle.com/docs/api-voices?utm_source=github&utm_medium=referral&utm_campaign=integration-pipecat-en).
The Free plan is for personal use.

Voice and model changes can be sent during a session with
`TTSUpdateSettingsFrame`. They apply from the next reply.

| Constructor argument | Default | Description |
| --- | --- | --- |
| `api_key` | required | Your Aniwaffle API key. |
| `base_url` | `wss://aniwaffle.com` | The server receives your key. Use an official host. For Waffle Mono Flash in Japan, set `wss://jp.aniwaffle.com` and explicitly select Flash. |

The service always aggregates text into sentences, since Aniwaffle generates a
sentence once it has all of it.

### Sample rate

The adapter requests 16-bit PCM at 24000, 44100 or 48000 Hz. For other
pipeline rates it requests 48000 Hz, then Pipecat resamples mono audio.
Every plan supports all three rates.

### Stereo

With `waffle:0.1-stereo-preview` the service produces two-channel frames.
Set the pipeline's `audio_out_sample_rate` to 24000, 44100 or 48000 and the
transport's `audio_out_channels=2`, and use a transport that plays stereo.

### Text limits

All sentences and tags in one reply count toward the workspace's
[per-request text limit](https://aniwaffle.com/docs/api-reference?utm_source=github&utm_medium=referral&utm_campaign=integration-pipecat-en#limits).
Keep each reply within that limit.

## What Aniwaffle receives

The official streaming endpoints at `aniwaffle.com` and `jp.aniwaffle.com` receive
the integration name and version in the `X-Aniwaffle-Client` header (for example,
`pipecat/0.1.1`) when the WebSocket opens. This can happen before the first
sentence arrives, even if the reply is interrupted. Aniwaffle uses this header
to measure use of the integration. It contains no user or workspace ID.
The API key still identifies the workspace. The selected server receives the
text, voice and model for synthesis. Custom endpoints omit the client header.

Links to Aniwaffle include referral tags to measure signups. The integration
sends no separate analytics request.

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
[Emotion and sound tags](https://aniwaffle.com/docs/emotion-tags?utm_source=github&utm_medium=referral&utm_campaign=integration-pipecat-en) for the full syntax.

Pipecat never splits a sentence inside a paired tag, so a tag can span several
sentences. Aniwaffle rejects text with an unknown tag, an unclosed tag or tags
nested out of order, so the service cleans each sentence before sending it:

- If a sentence's paired tags are unclosed or nested out of order, they are
  removed and the words are still spoken.
- Only human sounds use square brackets. The service removes invalid control
  cues such as `[happy]` and preserves ordinary text such as `[5 p.m.]` and `[Enter]`
  by escaping the opening bracket.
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
uv sync --locked --extra examples
```

Set `ANIWAFFLE_API_KEY`, `DEEPGRAM_API_KEY` and `OPENAI_API_KEY` in the
server environment, then run the following command. These services may bill
your account. For credential-free protocol checks, use the tests below.

```bash
uv run --locked --extra examples python examples/foundational.py --transport webrtc
```

Open the address printed by the runner, enable microphone access and connect.
Speak while the assistant is talking to interrupt it. `ANIWAFFLE_VOICE_ID`
optionally overrides the example's voice.

### Optional Japanese speech recognition

The example uses Deepgram's English default. To recognize Japanese in this
cloud example, replace its `stt` assignment with the following code.

```python
from pipecat.transcriptions.language import Language

stt = DeepgramSTTService(
    api_key=os.environ["DEEPGRAM_API_KEY"],
    settings=DeepgramSTTService.Settings(language=Language.JA),
)
```

Also ask the LLM to answer in Japanese in `SYSTEM_INSTRUCTION`. The TTS
language setting only guides sentence splitting. It does not change the
[recognizer's language](https://developers.deepgram.com/docs/models-languages-overview).

## Development

```bash
uv sync --locked
uv run --locked pytest
uv run --locked ruff check .
uv run --locked ruff format --check .
uv build
```

Tests use a local fake of the streaming API and do not need an API key. Report
issues on the [integration repository](https://github.com/NaryaAI/pipecat-aniwaffle/issues).

## License

Released under the [BSD 2-Clause License](LICENSE). The license covers
the code. The demo recording is for viewing only.
