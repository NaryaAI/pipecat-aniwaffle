"""Tests for AniwaffleTTSService against a local fake of ``WSS /v1/tts/stream``."""

import asyncio
import base64
import json

import pytest
from pipecat.frames.frames import (
    ErrorFrame,
    InterruptionFrame,
    LLMFullResponseEndFrame,
    LLMFullResponseStartFrame,
    LLMTextFrame,
    TTSAudioRawFrame,
    TTSSpeakFrame,
    TTSStartedFrame,
    TTSStoppedFrame,
    TTSUpdateSettingsFrame,
)
from pipecat.pipeline.worker import PipelineParams
from pipecat.tests import utils as test_utils
from pipecat.tests.utils import SleepFrame, run_test
from pipecat.utils.errors import ErrorCategory
from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed

from pipecat_aniwaffle import AniwaffleExpressionAdapter, AniwaffleTTSService, prepare_text

CHUNK = b"\x01\x00" * 480


def _wait_until(condition, timeout: float = 1):
    # Pipecat 1.18 only supports SleepFrame in its test frame driver.
    if hasattr(test_utils, "WaitUntilFrame"):
        return test_utils.WaitUntilFrame(condition, timeout=timeout)
    return SleepFrame(timeout)


class _FakeAniwaffle:
    """Answers each flush with one audio chunk per channel layout, then finishes on stop.

    ``fail_on_text`` sends an ``error`` event after that many text events. ``audio_delay``
    holds each flush's audio back, so a reply can be interrupted while it generates.
    """

    def __init__(self, fail_on_text: int | None = None, audio_delay: float = 0.0):
        self.finish_on: str | None = "stop"
        self.fail_on_text = fail_on_text
        self.audio_delay = audio_delay
        self.requests: list[dict] = []  # per connection: start request, texts, closed flag
        self.closed = asyncio.Event()
        self.audio_overrides: dict = {}

    async def handler(self, ws):
        now = asyncio.get_running_loop().time
        request = {"start": None, "texts": [], "events": [], "headers": dict(ws.request.headers)}
        request["connected_at"] = now()
        self.requests.append(request)
        seq = 0
        try:
            async for raw in ws:
                event = json.loads(raw)
                request["events"].append(event["event"])
                if event["event"] == "start":
                    request["start"] = event["request"]
                    request["started_at"] = now()
                elif event["event"] == "text":
                    request["texts"].append(event["text"])
                    if self.fail_on_text and len(request["texts"]) >= self.fail_on_text:
                        await ws.send(
                            json.dumps(
                                {
                                    "event": "error",
                                    "request_id": "rq_test",
                                    "code": "invalid_request",
                                    "retryable": False,
                                    "detail": None,
                                }
                            )
                        )
                        return
                elif event["event"] in ("flush", "stop"):
                    if self.audio_delay:
                        try:
                            await asyncio.wait_for(ws.wait_closed(), self.audio_delay)
                            return  # the client dropped the connection
                        except TimeoutError:
                            pass
                    seq += 1
                    start = request["start"]
                    stereo = start.get("model") in ("waffle:1.0-asmr", "waffle:0.1-stereo-preview")
                    audio = {
                        "event": "audio",
                        "request_id": "rq_test",
                        "context_id": start.get("context_id"),
                        "seq": seq,
                        "format": start["output_format"],
                        "audio": base64.b64encode(CHUNK * (2 if stereo else 1)).decode(),
                    }
                    if stereo:
                        audio["channels"] = 2
                    if request is self.requests[0]:
                        audio.update(self.audio_overrides)
                    await ws.send(json.dumps(audio))
                    if event["event"] == self.finish_on:
                        await ws.send(json.dumps({"event": "finish", "reason": "stop"}))
                        return
        except ConnectionClosed:
            pass
        finally:
            request["closed"] = True
            self.closed.set()


async def _run(fake: _FakeAniwaffle, frames: list, pipeline_params=None, **kwargs):
    async with serve(fake.handler, "127.0.0.1", 0) as server:
        host, port = next(iter(server.sockets)).getsockname()[:2]
        tts = AniwaffleTTSService(api_key="test-key", base_url=f"http://{host}:{port}", **kwargs)
        down, up = await asyncio.wait_for(
            run_test(tts, frames_to_send=frames, pipeline_params=pipeline_params), timeout=10
        )
    return down, up


def _reply(*texts: str) -> list:
    return [
        LLMFullResponseStartFrame(),
        *(LLMTextFrame(t) for t in texts),
        LLMFullResponseEndFrame(),
    ]


def _of(frames, kind):
    return [f for f in frames if isinstance(f, kind)]


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("<happy>Hi.</happy> [laughing]", "<happy>Hi.</happy> [laughing]"),
        ("<Happy>Hi</Happy> [Sighing]", "<happy>Hi</happy> [sighing]"),
        (
            "<happy><whispering>Hi</whispering></happy>",
            "<happy><whispering>Hi</whispering></happy>",
        ),
        ("<whispering><happy>Hi</happy></whispering>", "Hi"),  # nested out of order
        ("<happy><sad>Hi</sad></happy>", "Hi"),  # two emotions
        ("<happy>Hi", "Hi"),  # unclosed
        ("[happy] Hi. <sad>Oh.</sad>", " Hi. <sad>Oh.</sad>"),  # cues and spans don't mix
        ("[happy] Hi. [sad] Oh.", " Hi. Oh."),
        ("<b>Bold</b> and [smiles] done", "Bold and done"),
        ("Press [Enter] now", r"Press \[Enter] now"),
        ("Meet at [5 p.m.].", r"Meet at \[5 p.m.]."),
        ("次は[東京駅]です。", r"次は\[東京駅]です。"),
        ("Read [Note: A-17] [applause]", r"Read \[Note: A-17] \[applause]"),
        ("[whispering]Speak. [left:near]Here.", "Speak. Here."),
        ("[happy][laughing]Hi!", "[laughing]Hi!"),
        ("[face:joy][笑][smiles][moaning]Hi!", "Hi!"),
        # Tags that need a workspace setting are sent; Aniwaffle decides.
        (
            "<aroused><whispering>Hi</whispering></aroused> [Panting][licking]",
            "<aroused><whispering>Hi</whispering></aroused> [panting][licking]",
        ),
        ("<aroused><happy>Hi</happy></aroused>", "Hi"),  # two emotions
        ("[aroused]Hi!", "Hi!"),  # a paired tag in brackets
        (r"See [x<y\z].", r"See \[x\<y\\z]."),
        ("a<b and <3", "a\\<b and \\<3"),
        ("\\[Enter\\] and C:\\Users", "\\[Enter\\] and C:\\Users"),
        ("trailing \\", "trailing \\\\"),
        ("<<happy>> Hi [[laugh]]", " Hi "),
        ("<left:near>Hi</left:near>", "Hi"),  # positions need Waffle Stereo
        ("**散歩**に行こう。", "散歩に行こう。"),
        ("# Plan\n* `walk` and __rest__ \\*", "Plan\n walk and rest \\*"),
    ],
)
def test_prepare_text(text, expected):
    assert prepare_text(text) == expected


def test_prepare_text_keeps_positions_for_stereo():
    text = "<left:near><happy>Hi</happy></left:near> [right:far] x"
    assert prepare_text(text, stereo=True) == "<left:near><happy>Hi</happy></left:near> x"
    assert prepare_text("<happy><left:near>Hi</left:near></happy>", stereo=True) == "Hi"


def test_expression_adapter_wraps_words():
    adapter = AniwaffleExpressionAdapter()
    assert adapter.format_text("Hi.", ["happy", "whispering"], None) == (
        "<happy><whispering>Hi.</whispering></happy>"
    )
    assert adapter.format_text("Hi.", [], ["happy"]) == "Hi."
    assert adapter.format_sound("laughing") == "[laughing]"
    assert adapter.format_text("Hi. ", ["happy"], None) == "<happy>Hi.</happy> "
    capabilities = adapter.capabilities()
    assert capabilities.delivery_name("excited") == "happy"
    assert capabilities.delivery_name("whispering") == "whispering"
    offered = {term.name for term in (*capabilities.sounds, *capabilities.delivery)}
    assert offered.isdisjoint({"aroused", "panting", "licking"})


def test_requires_api_key():
    with pytest.raises(ValueError):
        AniwaffleTTSService(api_key="")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("[happy]次は[東京駅]です。", r"次は\[東京駅]です。"),
        ("Meet at [5 p.m.].", r"Meet at \[5 p.m.]."),
        ("Meet at [5 p.m. tomorrow].", r"Meet at \[5 p.m. tomorrow]."),
        ("次は[東京駅。北口！]です。", r"次は\[東京駅。北口！]です。"),
        ("[laughing]Press [Enter].", r"[laughing]Press \[Enter]."),
    ],
)
async def test_bracketed_text_sent_over_websocket(text, expected):
    fake = _FakeAniwaffle()
    down, up = await _run(fake, _reply(*text))
    assert [r["texts"] for r in fake.requests] == [[expected]]
    assert _of(down, TTSAudioRawFrame)
    assert not _of(up, ErrorFrame)


@pytest.mark.asyncio
async def test_reply_is_one_request_and_spans_are_never_split():
    fake = _FakeAniwaffle()
    down, up = await _run(
        fake,
        _reply("<happy>Good morning. It's", " sunny.</happy> Let's go out. ", "Bye."),
        pipeline_params=PipelineParams(audio_out_sample_rate=48000),
        settings=AniwaffleTTSService.Settings(voice="voice_1"),
    )

    assert len(fake.requests) == 1
    request = fake.requests[0]
    assert request["headers"]["authorization"] == "Bearer test-key"
    assert request["start"]["voice_id"] == "voice_1"
    assert request["start"]["model"] == "waffle:0.1-preview"
    assert request["start"]["output_format"] == "pcm_48000"
    assert request["events"][0] == "start" and request["events"][-1] == "stop"
    assert request["events"].count("flush") == len(request["texts"])
    # The span stays in one flushed segment, whatever sentences it holds.
    assert request["texts"] == ["<happy>Good morning. It's sunny.</happy> Let's go out.", "Bye."]

    audio = _of(down, TTSAudioRawFrame)
    assert len(audio) == len(request["texts"]) + 1
    assert {(f.sample_rate, f.num_channels, f.context_id) for f in audio} == {
        (48000, 1, request["start"]["context_id"])
    }
    assert len(_of(down, TTSStartedFrame)) == 1
    assert len(_of(down, TTSStoppedFrame)) == 1
    assert not _of(up, ErrorFrame)


@pytest.mark.asyncio
async def test_reply_connects_before_its_first_sentence():
    fake = _FakeAniwaffle()
    frames = [
        LLMFullResponseStartFrame(),
        SleepFrame(0.2),
        LLMFullResponseEndFrame(),  # no text, such as a reply with only a tool call
        LLMFullResponseStartFrame(),
        SleepFrame(0.5),
        LLMTextFrame("Hi."),
        LLMFullResponseEndFrame(),
    ]
    down, up = await _run(fake, frames)

    empty, reply = fake.requests
    assert empty["events"] == [] and empty["closed"]
    assert reply["events"] == ["start", "text", "flush", "stop"]
    assert reply["started_at"] - reply["connected_at"] > 0.4
    assert _of(down, TTSAudioRawFrame)
    assert not _of(up, ErrorFrame)


@pytest.mark.asyncio
async def test_unsupported_pipeline_rate_gets_48k_resampled():
    fake = _FakeAniwaffle()
    down, _ = await _run(
        fake, [TTSSpeakFrame("Hello.")], pipeline_params=PipelineParams(audio_out_sample_rate=16000)
    )
    assert fake.requests[0]["start"]["output_format"] == "pcm_48000"
    assert {f.sample_rate for f in _of(down, TTSAudioRawFrame)} == {16000}


@pytest.mark.asyncio
@pytest.mark.parametrize("model", ["waffle:1.0-asmr", "waffle:0.1-stereo-preview"])
async def test_stereo_model_gives_two_channel_frames(model):
    fake = _FakeAniwaffle()
    down, up = await _run(
        fake,
        [TTSSpeakFrame("<left:near>Over here.</left:near>")],
        pipeline_params=PipelineParams(audio_out_sample_rate=44100),
        settings=AniwaffleTTSService.Settings(model=model),
    )
    assert fake.requests[0]["start"]["output_format"] == "pcm_44100"
    assert fake.requests[0]["texts"] == ["<left:near>Over here.</left:near>"]
    audio = _of(down, TTSAudioRawFrame)
    assert audio and {(f.sample_rate, f.num_channels) for f in audio} == {(44100, 2)}
    assert not _of(up, ErrorFrame)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "bad_audio",
    [
        {"context_id": "a different turn"},
        {"seq": 2},
        {"seq": True},
        {"format": "pcm_8000"},
        {"channels": 2},
        {"channels": False},
        {"audio": "%%%"},
        {"audio": ""},
        {"audio": "AQ=="},
        {"audio": None},
    ],
)
async def test_bad_audio_is_rejected_and_next_reply_plays(bad_audio):
    fake = _FakeAniwaffle()
    fake.audio_overrides = bad_audio
    down, up = await _run(fake, [*_reply("First."), *_reply("Try again.")])
    assert len(fake.requests) == 2
    assert _of(up, ErrorFrame)
    audio = _of(down, TTSAudioRawFrame)
    assert [frame.audio for frame in audio] == [CHUNK, CHUNK]
    assert {frame.context_id for frame in audio} == {fake.requests[1]["start"]["context_id"]}


@pytest.mark.asyncio
async def test_error_reports_category_and_drops_rest_of_reply():
    fake = _FakeAniwaffle(fail_on_text=1)
    frames = [
        LLMFullResponseStartFrame(),
        LLMTextFrame("First sentence. "),
        SleepFrame(0.3),
        LLMTextFrame("Second sentence. "),
        SleepFrame(0.3),
        LLMTextFrame("Third."),
        LLMFullResponseEndFrame(),
        SleepFrame(0.3),
        *_reply("Next reply."),
    ]
    down, up = await _run(fake, frames)

    errors = _of(up, ErrorFrame)
    assert errors[0].category == ErrorCategory.APPLICATION
    assert "invalid_request" in errors[0].error
    # Each failed reply keeps one audio context, reported once for having no audio.
    assert ["no audio" in e.error for e in errors] == [False, True, False, True]
    assert len(_of(down, TTSStartedFrame)) == len(_of(down, TTSStoppedFrame)) == 2
    # The failed reply sent nothing more; the next reply opened a new request.
    assert [r["texts"] for r in fake.requests] == [["First sentence."], ["Next reply."]]


@pytest.mark.asyncio
async def test_interruption_drops_the_connection():
    fake = _FakeAniwaffle(audio_delay=5.0)
    frames = [
        LLMFullResponseStartFrame(),
        LLMTextFrame("A long sentence that is still generating. And"),
        SleepFrame(0.3),
        InterruptionFrame(),
        SleepFrame(0.3),
    ]
    started = asyncio.get_running_loop().time()
    down, up = await _run(fake, frames)
    assert fake.closed.is_set()
    assert asyncio.get_running_loop().time() - started < 3  # not left to generate for 5 s
    assert fake.requests[0]["events"] == ["start", "text", "flush"]
    assert not _of(down, TTSAudioRawFrame)
    assert not _of(up, ErrorFrame)


@pytest.mark.asyncio
async def test_expressive_conversation_sends_waffle_tags():
    fake = _FakeAniwaffle()
    await _run(
        fake,
        _reply("<<excited>> Great news! [[laugh]] <<whispering: Don't tell.>>"),
        pipeline_params=PipelineParams(enable_expressive_conversation=True),
    )
    sent = "".join(fake.requests[0]["texts"])
    assert "<happy>Great news!</happy>" in sent
    assert "[laughing]" in sent
    assert "<whispering>Don't tell.</whispering>" in sent
    assert "<<" not in sent and "[[" not in sent


@pytest.mark.asyncio
async def test_settings_update_applies_to_the_next_reply():
    fake = _FakeAniwaffle()
    update = AniwaffleTTSService.Settings(voice="voice_2", model="waffle:0.1-flash-preview")
    await _run(
        fake,
        [
            *_reply("First."),
            SleepFrame(0.2),
            TTSUpdateSettingsFrame(delta=update),
            *_reply("Second."),
        ],
    )
    starts = [r["start"] for r in fake.requests]
    assert [(s["voice_id"], s["model"]) for s in starts] == [
        ("builtin_voice_051", "waffle:0.1-preview"),
        ("voice_2", "waffle:0.1-flash-preview"),
    ]


@pytest.mark.asyncio
async def test_interruption_before_first_sentence_closes_idle_connection():
    fake = _FakeAniwaffle()
    frames = [
        LLMFullResponseStartFrame(),
        _wait_until(lambda: fake.requests),
        InterruptionFrame(),
        # The next reply or pipeline teardown must not be needed to close the socket.
        _wait_until(fake.closed.is_set, timeout=1),
        *_reply("Next reply."),
    ]
    down, up = await _run(fake, frames)
    assert fake.requests[0]["events"] == []
    assert fake.requests[1]["texts"] == ["Next reply."]
    assert len(_of(down, TTSStoppedFrame)) == 1
    assert not _of(up, ErrorFrame)


@pytest.mark.asyncio
async def test_stop_without_finish_reports_truncation_and_closes_connection():
    fake = _FakeAniwaffle()
    fake.finish_on = None
    frames = [*_reply("Hello."), _wait_until(fake.closed.is_set, timeout=2)]
    down, up = await _run(fake, frames, stop_frame_timeout_s=0.2)
    assert fake.requests[0]["events"] == ["start", "text", "flush", "stop"]
    assert _of(down, TTSAudioRawFrame)
    assert len(_of(down, TTSStoppedFrame)) == 1
    (error,) = _of(up, ErrorFrame)
    assert error.category == ErrorCategory.CONNECTIVITY
    assert "timed out" in error.error


@pytest.mark.asyncio
async def test_finish_before_stop_reports_truncation():
    fake = _FakeAniwaffle()
    fake.finish_on = "flush"
    frames = [
        LLMFullResponseStartFrame(),
        LLMTextFrame("First. And"),
        _wait_until(fake.closed.is_set),
        LLMTextFrame(" another."),
        LLMFullResponseEndFrame(),
    ]
    down, up = await _run(fake, frames)
    assert [r["events"] for r in fake.requests] == [["start", "text", "flush"]]
    assert len(_of(down, TTSStoppedFrame)) == 1
    (error,) = _of(up, ErrorFrame)
    assert error.category == ErrorCategory.SERVER
    assert "finish before stop" in error.error


def test_marker_uses_installed_version_and_omits_invalid_metadata(tmp_path, monkeypatch):
    from pipecat_aniwaffle import tts

    monkeypatch.setattr(tts, "__file__", str(tmp_path / "pipecat_aniwaffle" / "tts.py"))
    monkeypatch.setattr(tts.metadata, "version", lambda name: "1.2.10")
    assert tts._client_marker() == "pipecat/1.2.10"
    monkeypatch.setattr(tts.metadata, "version", lambda name: "bad\nheader")
    assert tts._client_marker() is None

    def missing(name):
        raise tts.metadata.PackageNotFoundError(name)

    monkeypatch.setattr(tts.metadata, "version", missing)
    assert tts._client_marker() is None


def test_marker_matches_distribution_version():
    import tomllib
    from pathlib import Path

    from pipecat_aniwaffle import tts

    root = Path(__file__).resolve().parents[1]
    version = tomllib.loads((root / "pyproject.toml").read_text())["project"]["version"]
    assert tts._CLIENT == f"pipecat/{version}"


@pytest.mark.asyncio
@pytest.mark.parametrize("host", ["aniwaffle.com", "jp.aniwaffle.com"])
async def test_first_party_header(monkeypatch, host):
    from pipecat_aniwaffle import tts

    fake = _FakeAniwaffle()
    async with serve(fake.handler, "127.0.0.1", 0) as server:
        local = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}/v1/tts/stream"
        original = AniwaffleTTSService._websocket_connect

        async def redirect_to_fixture(self, uri, **kwargs):
            assert uri == f"wss://{host}/v1/tts/stream"
            return await original(self, local, **kwargs)

        monkeypatch.setattr(AniwaffleTTSService, "_websocket_connect", redirect_to_fixture)
        service = AniwaffleTTSService(api_key="test-key", base_url=f"https://{host}/")
        await run_test(service, frames_to_send=[TTSSpeakFrame("Hello.")])
    assert fake.requests[0]["headers"]["x-aniwaffle-client"] == tts._CLIENT


@pytest.mark.asyncio
async def test_custom_endpoint_has_no_client_marker():
    fake = _FakeAniwaffle()
    await _run(fake, [TTSSpeakFrame("Hello.")])
    assert "x-aniwaffle-client" not in fake.requests[0]["headers"]


@pytest.mark.asyncio
async def test_redirect_does_not_replay_client_header_or_credentials(monkeypatch):
    from pipecat_aniwaffle import tts

    fake = _FakeAniwaffle()
    sent = []
    async with serve(fake.handler, "127.0.0.1", 0) as destination:
        port = destination.sockets[0].getsockname()[1]

        async def redirect(connection, request):
            sent.append(dict(request.headers))
            response = connection.respond(302, "Redirect")
            response.headers["Location"] = f"ws://127.0.0.1:{port}/v1/tts/stream"
            return response

        async with serve(fake.handler, "127.0.0.1", 0, process_request=redirect) as server:
            url = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"
            monkeypatch.setattr(tts, "_OFFICIAL_STREAMS", {url + "/v1/tts/stream"})
            service = AniwaffleTTSService(api_key="test-key", base_url=url)
            await run_test(service, frames_to_send=[TTSSpeakFrame("Hello.")])
    assert sent[0]["x-aniwaffle-client"] == tts._CLIENT
    assert sent[0]["authorization"] == "Bearer test-key"
    assert "x-aniwaffle-client" not in fake.requests[0]["headers"]
    assert "authorization" not in fake.requests[0]["headers"]
