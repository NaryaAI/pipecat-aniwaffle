"""Aniwaffle text-to-speech service for Pipecat.

Streams speech from the Aniwaffle WebSocket endpoint (``WSS /v1/tts/stream``).
See https://aniwaffle.com/docs/api-tts-stream for the protocol and
https://aniwaffle.com/docs/emotion-tags for the tags.
"""

import asyncio
import base64
import binascii
import json
import re
import tomllib
from collections.abc import AsyncGenerator
from dataclasses import dataclass
from importlib import metadata
from pathlib import Path

from loguru import logger
from pipecat.adapters.tts.base_expression_adapter import BaseExpressionAdapter
from pipecat.expressive.expression import (
    ExpressionCapabilities,
    ExpressionDelivery,
    ExpressionSound,
    ExpressionTerm,
)
from pipecat.frames.frames import (
    ErrorFrame,
    Frame,
    InterruptionFrame,
    TTSAudioRawFrame,
    TTSStoppedFrame,
)
from pipecat.processors.frame_processor import FrameDirection
from pipecat.services.settings import TTSSettings
from pipecat.services.tts_service import TextAggregationMode, WebsocketTTSService
from pipecat.utils.errors import ErrorCategory
from pipecat.utils.text.skip_tags_aggregator import SkipTagsAggregator
from pipecat.utils.tracing.service_decorators import traced_tts
from websockets.asyncio.client import ClientConnection
from websockets.exceptions import ConnectionClosed


def _client_marker() -> str | None:
    """Use this distribution's version, including when running from a source checkout."""
    package = Path(__file__).resolve().parent
    try:
        if package.parent.name == "src":
            manifest = package.parent.parent / "pyproject.toml"
            version = tomllib.loads(manifest.read_text(encoding="utf-8"))["project"]["version"]
        else:
            version = metadata.version("pipecat-aniwaffle")
    except (metadata.PackageNotFoundError, KeyError, OSError, ValueError, TypeError):
        return None
    if isinstance(version, str) and re.fullmatch(r"[0-9A-Za-z][0-9A-Za-z.+-]{0,39}", version):
        return f"pipecat/{version}"
    return None


_CLIENT = _client_marker()
_OFFICIAL_STREAMS = {
    "wss://aniwaffle.com/v1/tts/stream",
    "wss://jp.aniwaffle.com/v1/tts/stream",
}

_DEFAULT_MODEL = "waffle:0.1-preview"  # Waffle Mono
_DEFAULT_VOICE = "builtin_voice_051"  # Maki

# The PCM rates Aniwaffle streams. Another pipeline rate gets 48 kHz, resampled by Pipecat.
_SAMPLE_RATES = (24000, 44100, 48000)
_FALLBACK_SAMPLE_RATE = 48000

# First audio of a reply can take a second or two; the 3 s default leaves little room.
_STOP_FRAME_TIMEOUT_SECONDS = 10.0

EMOTION_TAGS = ("happy", "sad", "angry", "afraid", "disgusted", "surprised", "embarrassed")
DELIVERY_TAGS = ("whispering", "shouting")
POSITION_TAGS = ("center", "left:near", "left:far", "right:near", "right:far")
SOUND_TAGS = ("sighing", "gasping", "sniffing", "laughing", "groaning", "crying", "coughing")

# Tags that need a workspace setting. They are sent like any other tag and Aniwaffle decides
# whether the key may use them; the expression adapter doesn't offer them to the LLM.
_GATED_EMOTION_TAGS = ("aroused",)
_GATED_SOUND_TAGS = ("panting", "licking")

# Known non-Waffle directions, which are not spoken.
_UNSUPPORTED_CUES = {"smiles", "face:joy", "笑", "moaning"}

# Paired tags nest in this order, from outside to inside.
_SPAN_RANK = {
    **dict.fromkeys(POSITION_TAGS, 0),
    **dict.fromkeys((*EMOTION_TAGS, *_GATED_EMOTION_TAGS), 1),
    **dict.fromkeys(DELIVERY_TAGS, 2),
}

_MARKUP = re.compile(
    r"(?P<escape>\\[\s\S])"  # an escaped character, kept
    r"|<<[^<>\n]*>>|\[\[[^\[\]\n]*\]\]"  # Pipecat expression tags left in the text
    r"|\*+|`+|__+|^[ \t]*#{1,6}[ \t]+"  # Markdown emphasis, code and heading markers
    r"|<(?P<close>/?)(?P<tag>[A-Za-z][^<>\n]*)>"
    r"|\[(?P<cue>[^\[\]\n]*)\]"
    r"|(?P<literal>[\[<\\])",
    re.MULTILINE,
)

_ERROR_CATEGORIES = {
    # Rejected text fails only its own reply, so it doesn't cost the service its usability.
    "invalid_request": ErrorCategory.APPLICATION,
    "invalid_voice": ErrorCategory.INVALID_REQUEST,
    "unsupported_output_format": ErrorCategory.INVALID_REQUEST,
    "unauthorized": ErrorCategory.AUTHENTICATION,
    "api_key_disabled": ErrorCategory.AUTHENTICATION,
    "insufficient_credit": ErrorCategory.QUOTA,
    "capability_disabled": ErrorCategory.AUTHORIZATION,
    "organization_suspended": ErrorCategory.AUTHORIZATION,
    "rate_limited": ErrorCategory.RATE_LIMIT,
    "provider_error": ErrorCategory.SERVER,
    "provider_unavailable": ErrorCategory.SERVER,
    "dependency_unavailable": ErrorCategory.SERVER,
    "internal_error": ErrorCategory.SERVER,
}


def is_stereo_model(model: str | None) -> bool:
    """Whether a model ID names a two-channel Waffle model."""
    # Today's ID is waffle:0.1-stereo-preview. Read channels from GET /v1/models
    # if IDs stop saying so.
    return "stereo" in (model or "")


def prepare_text(text: str, *, stereo: bool = False) -> str:
    r"""Make text safe to send to Aniwaffle as one flushed segment.

    Aniwaffle rejects a segment with an unknown tag, an unclosed span or spans
    nested out of order, and speaks nothing for it. This keeps the Waffle tags
    the model accepts and removes other tag-like markup, such as ``<b>`` or
    ``[smiles]``, so the words are still spoken:

    - Paired emotion and delivery tags (``<happy>…</happy>``), and position tags
      when ``stereo`` is set, are kept when they are balanced and nested
      position, emotion, delivery. Otherwise all paired tags in the segment are
      removed and its words are kept.
    - Only sound tags use brackets. Drop malformed control cues, but preserve
      ordinary bracketed text by escaping its opening bracket.
    - Markdown emphasis, code and heading markers (``**``, ``*``, ``__``,
      backticks, a leading ``#``) are removed, since they change the speech.
    - Backslash escapes such as ``\[`` are kept. A ``[`` or ``<`` that doesn't
      start a tag, and a trailing ``\``, are escaped so they are spoken as text.

    Args:
        text: The text of one segment.
        stereo: Whether the segment is for Waffle Stereo, which takes position tags.

    Returns:
        The text to send.
    """
    parts: list[str] = []
    spans: list[tuple[int, str, bool]] = []  # (index in parts, name, closing)
    last = 0
    for match in _MARKUP.finditer(text):
        parts.append(text[last : match.start()])
        last = match.end()
        if match["escape"]:
            parts.append(match["escape"])
        elif match["literal"]:
            parts.append("\\" + match["literal"])
        elif match["tag"] is not None:
            name = match["tag"].strip().lower()
            if name in _SPAN_RANK and (stereo or name not in POSITION_TAGS):
                spans.append((len(parts), name, bool(match["close"])))
                parts.append(f"<{match['close']}{name}>")
            else:
                parts.append("")
        elif match["cue"] is not None:
            name = match["cue"].strip().lower()
            if name in SOUND_TAGS or name in _GATED_SOUND_TAGS:
                parts.append(f"[{name}]")
            elif name not in _SPAN_RANK and name not in _UNSUPPORTED_CUES:
                # Waffle rejects unescaped bracketed text, including times and key names.
                literal = match["cue"].replace("\\", "\\\\").replace("<", "\\<")
                parts.append(f"\\[{literal}]")
        else:
            parts.append("")
    parts.append(text[last:])

    if not _spans_valid([(name, closing) for _, name, closing in spans]):
        for index, _, _ in spans:
            parts[index] = ""
    return re.sub(r"[ \t]{2,}", " ", "".join(parts))


def _spans_valid(spans: list[tuple[str, bool]]) -> bool:
    open_spans: list[str] = []
    for name, closing in spans:
        if closing:
            if not open_spans or open_spans.pop() != name:
                return False
        elif open_spans and _SPAN_RANK[open_spans[-1]] >= _SPAN_RANK[name]:
            return False
        else:
            open_spans.append(name)
    return not open_spans


_HAPPY = ["happy"]
_SAD = ["sad"]
_ANGRY = ["angry"]
_AFRAID = ["afraid"]

# Universal names Waffle performs by one of its own tags. Names Waffle declares
# itself (happy, sad, angry, ...) need no entry.
_VOCABULARY: dict[ExpressionDelivery | ExpressionSound, list[str]] = {
    **dict.fromkeys(
        [
            ExpressionDelivery.AMUSED,
            ExpressionDelivery.DELIGHTED,
            ExpressionDelivery.ELATED,
            ExpressionDelivery.ENTHUSIASTIC,
            ExpressionDelivery.EUPHORIC,
            ExpressionDelivery.EXCITED,
            ExpressionDelivery.PLAYFUL,
            ExpressionDelivery.TRIUMPHANT,
            ExpressionDelivery.WARM,
        ],
        _HAPPY,
    ),
    **dict.fromkeys(
        [
            ExpressionDelivery.CRYING,
            ExpressionDelivery.DEJECTED,
            ExpressionDelivery.DEPRESSED,
            ExpressionDelivery.DISAPPOINTED,
            ExpressionDelivery.HURT,
            ExpressionDelivery.LONELY,
            ExpressionDelivery.MELANCHOLIC,
            ExpressionDelivery.SOMBER,
            ExpressionDelivery.UNHAPPY,
        ],
        _SAD,
    ),
    **dict.fromkeys(
        [
            ExpressionDelivery.AGITATED,
            ExpressionDelivery.ANNOYED,
            ExpressionDelivery.FRUSTRATED,
            ExpressionDelivery.MAD,
            ExpressionDelivery.OUTRAGED,
        ],
        _ANGRY,
    ),
    **dict.fromkeys(
        [ExpressionDelivery.FEARFUL, ExpressionDelivery.PANICKED, ExpressionDelivery.SCARED],
        _AFRAID,
    ),
    ExpressionDelivery.APPALLED: ["disgusted"],
    ExpressionDelivery.AMAZED: ["surprised"],
    ExpressionDelivery.ASHAMED: ["embarrassed"],
    ExpressionDelivery.SHEEPISH: ["embarrassed"],
    ExpressionDelivery.LOUD: ["shouting"],
    ExpressionDelivery.SCREAMING: ["shouting"],
    **dict.fromkeys(
        [
            ExpressionSound.CACKLE,
            ExpressionSound.CHUCKLE,
            ExpressionSound.GIGGLE,
            ExpressionSound.LAUGH,
            ExpressionSound.LAUGH_HARDER,
            ExpressionSound.START_LAUGHING,
        ],
        ["laughing"],
    ),
    ExpressionSound.SIGH: ["sighing"],
    ExpressionSound.GASP: ["gasping"],
    ExpressionSound.SNIFF: ["sniffing"],
    ExpressionSound.SNIFFLE: ["sniffing"],
    ExpressionSound.GROAN: ["groaning"],
    ExpressionSound.CRY: ["crying"],
    ExpressionSound.SOB: ["crying"],
    ExpressionSound.COUGH: ["coughing"],
}


class AniwaffleExpressionAdapter(BaseExpressionAdapter):
    """Formats expression tags as Waffle tags.

    Part of expressive conversation (alpha). An emotion and a delivery
    (whispering or shouting) are paired tags around the words, with the
    delivery inside the emotion, so every formatted run of words closes its own
    tags. Sounds are bracket tags such as ``[laughing]``. Waffle has no pause
    or emphasis tags.
    """

    def capabilities(self) -> ExpressionCapabilities:
        """Waffle's emotion, delivery and sound tags."""
        return ExpressionCapabilities(
            sounds=[ExpressionTerm(name) for name in SOUND_TAGS],
            delivery=[ExpressionTerm(name) for name in (*EMOTION_TAGS, *DELIVERY_TAGS)],
            service_vocabulary=_VOCABULARY,
        )

    def format_text(
        self, text: str, delivery: list[str], previous_delivery: list[str] | None
    ) -> str:
        """Wrap the words in their emotion and delivery tags."""
        emotion = next((name for name in reversed(delivery) if name in EMOTION_TAGS), None)
        manner = next((name for name in reversed(delivery) if name in DELIVERY_TAGS), None)
        # Keep the separator before a following sound outside the delivery span.
        words = text.rstrip()
        if not words:
            return text
        separator = text[len(words) :]
        for name in (manner, emotion):
            if name:
                words = f"<{name}>{words}</{name}>"
        return words + separator

    def format_sound(self, name: str) -> str:
        """Format a sound tag."""
        return f"[{name}]"


@dataclass
class AniwaffleTTSSettings(TTSSettings):
    """Settings for AniwaffleTTSService.

    ``voice`` is a voice ID from ``GET /v1/voices`` and ``model`` a model ID
    from ``GET /v1/models``. ``language`` is not sent to Aniwaffle; it only
    guides Pipecat's sentence splitting. A change takes effect from the next
    reply.
    """


@dataclass(eq=False)
class _Reply:
    """One streaming request: the text of one Pipecat audio context."""

    context_id: str
    # The connection opens when the turn starts and the request with the first text.
    connecting: asyncio.Task | None = None
    websocket: ClientConnection | None = None
    connect_error: Exception | None = None
    sample_rate: int = _FALLBACK_SAMPLE_RATE
    stereo: bool = False
    # Receives the request's audio, from when start is sent.
    task: asyncio.Task | None = None
    # No more text is sent: the reply was stopped, or it failed.
    ended: bool = False
    # The base class sent all of the context's text (flush_audio ran).
    stopped: bool = False
    # The receive loop ended, even if the closing handshake is still in progress.
    received_end: bool = False


def _decode_pcm(event: dict, reply: _Reply, seq: int) -> bytes:
    """Validate the wire format before Pipecat labels and plays the PCM."""
    channels = 2 if reply.stereo else 1
    if event.get("context_id") != reply.context_id:
        raise ValueError("Unexpected Aniwaffle audio context")
    if type(event.get("seq")) is not int or event["seq"] != seq:
        raise ValueError("Unexpected Aniwaffle audio sequence")
    if event.get("format") != f"pcm_{reply.sample_rate}":
        raise ValueError("Unexpected Aniwaffle audio format")
    count = event.get("channels", 1)
    if type(count) is not int or count != channels:
        raise ValueError("Unexpected Aniwaffle channel count")
    try:
        audio = base64.b64decode(event["audio"], validate=True)
    except (KeyError, binascii.Error, ValueError, TypeError):
        raise ValueError("Invalid Aniwaffle audio encoding") from None
    if not audio or len(audio) % (2 * channels):
        raise ValueError("Invalid Aniwaffle PCM length")
    return audio


class AniwaffleTTSService(WebsocketTTSService):
    """Aniwaffle WebSocket text-to-speech service.

    Each reply (one Pipecat audio context) is one streaming request on its own
    connection, which opens when the reply starts, while the LLM writes its
    first sentence. Every sentence is sent with a flush, so Aniwaffle starts
    speaking it at once, and the reply's end sends ``stop``. Sentences are
    never split inside a paired tag such as ``<happy>…</happy>``, so a tag can
    span several sentences.

    An interruption drops the interrupted reply's connection, which ends its
    generation. A reply that fails reports the error and speaks no more of its
    text; the next reply starts a new request.

    The audio is 16-bit PCM at the pipeline's output sample rate when it is
    24000, 44100 or 48000 Hz, and 48000 Hz resampled by Pipecat otherwise.
    Waffle Stereo (``waffle:0.1-stereo-preview``) produces two-channel frames
    and needs one of those output rates and a transport with
    ``audio_out_channels=2``.

    Example::

        tts = AniwaffleTTSService(
            api_key=os.getenv("ANIWAFFLE_API_KEY"),
            settings=AniwaffleTTSService.Settings(voice="YOUR_VOICE_ID"),
        )
    """

    Settings = AniwaffleTTSSettings
    _settings: Settings
    expression_adapter_class = AniwaffleExpressionAdapter

    def __init__(
        self,
        *,
        api_key: str,
        base_url: str = "wss://aniwaffle.com",
        settings: Settings | None = None,
        **kwargs,
    ):
        """Initialize the Aniwaffle TTS service.

        Args:
            api_key: Aniwaffle API key.
            base_url: Aniwaffle host. ``https://`` URLs are converted to
                ``wss://``. Defaults to ``wss://aniwaffle.com``.
            settings: Runtime-updatable settings. Defaults to Waffle Mono
                (``waffle:0.1-preview``) and a built-in voice.
            **kwargs: Additional arguments passed to ``WebsocketTTSService``.
                Text is always aggregated into sentences, since Aniwaffle
                generates a sentence once it has all of it.
        """
        if not api_key:
            raise ValueError("Aniwaffle API key is required")
        if kwargs.get("text_aggregation_mode") == TextAggregationMode.TOKEN:
            logger.warning("AniwaffleTTSService aggregates text into sentences; ignoring TOKEN")
        kwargs["text_aggregation_mode"] = TextAggregationMode.SENTENCE
        # Publish a stop frame even on an idle timeout. An explicit stop takes precedence.
        kwargs.setdefault("push_stop_frames", True)
        kwargs.setdefault("stop_frame_timeout_s", _STOP_FRAME_TIMEOUT_SECONDS)

        default_settings = AniwaffleTTSSettings(
            model=_DEFAULT_MODEL, voice=_DEFAULT_VOICE, language=None
        )
        if settings is not None:
            default_settings.apply_update(settings)

        super().__init__(push_start_frame=True, settings=default_settings, **kwargs)

        self._api_key = api_key
        self._url = re.sub(r"^http", "ws", base_url.rstrip("/")) + "/v1/tts/stream"
        self._replies: dict[str, _Reply] = {}
        # Keep tagged speech and literal bracketed phrases in one segment.
        self._text_aggregator = SkipTagsAggregator(
            [(f"<{name}>", f"</{name}>") for name in _SPAN_RANK] + [("[", "]")],
            aggregation_type=TextAggregationMode.SENTENCE,
            language=self._text_aggregator.language,
        )

    def can_generate_metrics(self) -> bool:
        """Check if this service can generate processing metrics.

        Returns:
            True, as Aniwaffle supports metrics generation.
        """
        return True

    @traced_tts
    async def run_tts(self, text: str, context_id: str) -> AsyncGenerator[Frame | None, None]:
        """Send one sentence of a reply to Aniwaffle.

        Args:
            text: The sentence to speak.
            context_id: The audio context of the reply it belongs to.

        Yields:
            None, as the audio arrives on the reply's receive task; or an
            ErrorFrame if the reply couldn't be started.
        """
        reply = self._replies.get(context_id)
        if reply and reply.ended:
            logger.debug(f"{self}: skipping text for a failed reply")
            return
        stereo = reply.stereo if reply and reply.task else is_stereo_model(self._settings.model)
        text = prepare_text(text, stereo=stereo)
        if not text.strip():
            return
        try:
            reply = reply or self._open_reply(context_id)
            if not reply.task:
                await self._start_reply(reply)
            await reply.websocket.send(json.dumps({"event": "text", "text": text}))
            await reply.websocket.send(json.dumps({"event": "flush"}))
            await self.start_tts_usage_metrics(text)
        except ConnectionClosed:
            # The reply's receive task reports why the connection closed.
            return
        except Exception as e:
            yield ErrorFrame(error=f"{self} error: {e}", exception=e)
            return
        yield None

    async def flush_audio(self, context_id: str | None = None):
        """End the reply: Aniwaffle speaks any text left and finishes the request.

        Args:
            context_id: The audio context whose text is complete.
        """
        context_id = context_id or self.get_active_audio_context_id()
        if not context_id:
            return
        reply = self._replies.get(context_id)
        if reply is None or reply.ended or not reply.task:
            # No request is left to end the audio context: nothing was sent, or
            # the reply failed.
            if reply:
                await self._abort(reply)
            await self._close_audio_context(context_id)
            return
        # The wait for the tail starts here, not at the previous sentence's last audio.
        self._refresh_audio_context(context_id)
        reply.stopped = True
        reply.ended = True
        try:
            await reply.websocket.send(json.dumps({"event": "stop"}))
        except ConnectionClosed:
            pass  # reported by the receive task

    async def on_audio_context_completed(self, context_id: str):
        """Abort an idle reply whose receive loop outlived Pipecat's playback timeout."""
        reply = self._replies.get(context_id)
        if reply and reply.stopped and not reply.received_end:
            await self._abort(reply)
            await self.push_error(
                error_msg=f"{self}: timed out waiting for finish after stop",
                category=ErrorCategory.CONNECTIVITY,
            )
        await super().on_audio_context_completed(context_id)

    async def _handle_interruption(self, frame: InterruptionFrame, direction: FrameDirection):
        # Before the first sentence there is a connection but no audio context,
        # so Pipecat won't call on_audio_context_interrupted for it.
        reply = self._replies.get(self._turn_context_id)
        await super()._handle_interruption(frame, direction)
        if reply and not reply.task and self._turn_context_id != reply.context_id:
            await self._abort(reply)

    async def on_audio_context_interrupted(self, context_id: str):
        """Drop the interrupted reply's connection, which ends its generation."""
        await self.stop_all_metrics()
        reply = self._replies.get(context_id)
        if reply:
            await self._abort(reply)
        await super().on_audio_context_interrupted(context_id)

    async def on_turn_context_created(self, context_id: str):
        """Connect for the reply while the LLM writes its first sentence.

        The connection handshake is most of the wait for a reply's first audio.
        """
        await super().on_turn_context_created(context_id)
        self._open_reply(context_id)

    async def on_turn_context_completed(self):
        """Drop the reply's connection if its request was never ended with ``stop``."""
        reply = self._replies.get(self._turn_context_id)
        await super().on_turn_context_completed()
        # It had no text to speak, or it failed, or its audio context ended
        # before the turn did.
        if reply and not reply.stopped:
            await self._abort(reply)

    def _open_reply(self, context_id: str) -> _Reply:
        reply = _Reply(context_id)
        reply.connecting = self.create_task(
            self._connect_reply(reply), name=f"aniwaffle-connect-{context_id}"
        )
        self._replies[context_id] = reply
        return reply

    async def _connect_reply(self, reply: _Reply):
        try:
            headers = {"Authorization": f"Bearer {self._api_key}"}
            if _CLIENT and self._url in _OFFICIAL_STREAMS:
                headers["X-Aniwaffle-Client"] = _CLIENT
            # A redirect must not replay the original handshake headers.
            reply.websocket = await self._websocket_connect(
                self._url,
                additional_headers=iter(headers.items()),
                max_size=None,
            )
        except Exception as e:
            reply.connect_error = e  # raised when the reply's first text is sent

    async def _start_reply(self, reply: _Reply):
        """Send the request's ``start`` with the current settings and receive its audio."""
        model = self._settings.model
        reply.stereo = is_stereo_model(model)
        reply.sample_rate = (
            self.sample_rate if self.sample_rate in _SAMPLE_RATES else _FALLBACK_SAMPLE_RATE
        )
        if reply.stereo and reply.sample_rate != self.sample_rate:
            # Pipecat's resamplers are mono, so stereo must arrive at the output rate.
            raise ValueError(
                f"Waffle Stereo needs an output sample rate of 24000, 44100 or 48000 Hz, "
                f"not {self.sample_rate}"
            )
        await reply.connecting
        if reply.connect_error:
            raise reply.connect_error
        reply.task = self.create_task(
            self._receive_reply(reply), name=f"aniwaffle-{reply.context_id}"
        )
        request = {
            "voice_id": self._settings.voice,
            "output_format": f"pcm_{reply.sample_rate}",
            "context_id": reply.context_id,
        }
        if model:
            request["model"] = model
        await reply.websocket.send(json.dumps({"event": "start", "request": request}))

    async def _receive_reply(self, reply: _Reply):
        """Queue one reply's audio, then close its connection (and audio context, if stopped)."""
        seq = 0
        try:
            async for message in reply.websocket:
                event = json.loads(message)
                kind = event.get("event")
                if kind == "audio":
                    seq += 1
                    audio = _decode_pcm(event, reply, seq)
                    await self.append_to_audio_context(
                        reply.context_id,
                        TTSAudioRawFrame(
                            audio=audio,
                            sample_rate=reply.sample_rate,
                            num_channels=2 if reply.stereo else 1,
                            context_id=reply.context_id,
                        ),
                    )
                elif kind == "error":
                    code = event.get("code")
                    if not isinstance(code, str) or code not in _ERROR_CATEGORIES:
                        code = "unknown_error"
                    await self.push_error(
                        error_msg=f"{self} error {code}",
                        category=_ERROR_CATEGORIES.get(code, ErrorCategory.UNKNOWN),
                    )
                    break
                elif kind == "finish":
                    if not reply.stopped:
                        await self.push_error(
                            error_msg=f"{self}: received finish before stop",
                            category=ErrorCategory.SERVER,
                        )
                    break
            else:
                await self.push_error(
                    error_msg=f"{self}: connection closed before the reply finished",
                    category=ErrorCategory.CONNECTIVITY,
                )
        except ConnectionClosed as e:
            await self.push_error(
                error_msg=f"{self}: connection lost: {e}",
                exception=e,
                category=ErrorCategory.CONNECTIVITY,
            )
        except Exception as e:
            await self.push_error(error_msg=f"{self} error: {e}", exception=e)

        reply.received_end = True
        reply.ended = True
        # A reply that failed before its end keeps its audio context until
        # flush_audio closes it, so the rest of the turn doesn't open another.
        if reply.stopped:
            await self._close_audio_context(reply.context_id)
        # Kept until closed, so a teardown in the meantime drops the connection.
        await reply.websocket.close()
        if reply.stopped:
            self._forget(reply)

    async def _close_audio_context(self, context_id: str):
        if self.audio_context_available(context_id):
            await self.append_to_audio_context(context_id, TTSStoppedFrame(context_id=context_id))
            await self.remove_audio_context(context_id)

    def _forget(self, reply: _Reply):
        if self._replies.get(reply.context_id) is reply:
            del self._replies[reply.context_id]

    async def _abort(self, reply: _Reply):
        """Stop a reply at once: a closing handshake waits for generation to stop."""
        self._forget(reply)
        reply.ended = True
        for task in (reply.connecting, reply.task):
            if task:
                await self.cancel_task(task)
        if reply.websocket:
            reply.websocket.transport.abort()

    async def _disconnect(self):
        await super()._disconnect()
        await self._disconnect_websocket()

    async def _connect_websocket(self):
        """Nothing to connect: each reply opens its own connection in ``run_tts``."""

    async def _disconnect_websocket(self):
        """Drop the connections of replies still running."""
        for reply in list(self._replies.values()):
            await self._abort(reply)

    async def _receive_messages(self):
        """Unused: each reply's connection has its own receive task."""
