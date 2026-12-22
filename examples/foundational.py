"""Run a browser voice conversation with Aniwaffle speech output.

Run from the repository root with server-side environment variables.
See the README for installation and browser instructions.
"""

import os

from loguru import logger
from pipecat.audio.vad.silero import SileroVADAnalyzer
from pipecat.frames.frames import LLMRunFrame
from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.worker import PipelineParams, PipelineWorker
from pipecat.processors.aggregators.llm_context import LLMContext
from pipecat.processors.aggregators.llm_response_universal import (
    LLMContextAggregatorPair,
    LLMUserAggregatorParams,
)
from pipecat.runner.types import RunnerArguments
from pipecat.runner.utils import create_transport
from pipecat.services.deepgram.stt import DeepgramSTTService
from pipecat.services.openai.llm import OpenAILLMService
from pipecat.transports.base_transport import TransportParams
from pipecat.workers.runner import WorkerRunner

from pipecat_aniwaffle import AniwaffleTTSService

SYSTEM_INSTRUCTION = (
    "You are a cheerful anime character in a voice conversation. Your replies are "
    "spoken aloud, so keep them brief and avoid lists, emojis and formatting. "
    "To color your voice, wrap words in one emotion tag: <happy>, <sad>, <angry>, "
    "<afraid>, <disgusted>, <surprised> or <embarrassed>, closing it like "
    "<happy>So good to see you!</happy>. For a quieter or louder voice, put "
    "<whispering> or <shouting> inside the emotion tag. Add a sound where it "
    "happens naturally: [laughing], [sighing], [gasping] or [sniffing]. "
    "Use tags sparingly, on one sentence at a time, and close each tag before the "
    "next sentence starts."
)


async def bot(runner_args: RunnerArguments):
    transport = await create_transport(
        runner_args,
        {
            "webrtc": lambda: TransportParams(
                audio_in_enabled=True,
                audio_out_enabled=True,
            ),
        },
    )

    stt = DeepgramSTTService(api_key=os.environ["DEEPGRAM_API_KEY"])

    voice = os.getenv("ANIWAFFLE_VOICE_ID")
    tts = AniwaffleTTSService(
        api_key=os.environ["ANIWAFFLE_API_KEY"],
        settings=AniwaffleTTSService.Settings(voice=voice) if voice else None,
    )

    llm = OpenAILLMService(
        api_key=os.environ["OPENAI_API_KEY"],
        settings=OpenAILLMService.Settings(system_instruction=SYSTEM_INSTRUCTION),
    )

    context = LLMContext()
    user_aggregator, assistant_aggregator = LLMContextAggregatorPair(
        context,
        user_params=LLMUserAggregatorParams(vad_analyzer=SileroVADAnalyzer()),
    )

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

    worker = PipelineWorker(
        pipeline,
        params=PipelineParams(
            # Use a rate available on all Aniwaffle plans.
            audio_out_sample_rate=24000,
            enable_metrics=True,
            enable_usage_metrics=True,
        ),
        idle_timeout_secs=runner_args.pipeline_idle_timeout_secs,
    )
    runner = WorkerRunner(handle_sigint=runner_args.handle_sigint)
    await runner.add_workers(worker)

    @transport.event_handler("on_client_connected")
    async def on_client_connected(transport, client):
        logger.info("Client connected")
        context.add_message({"role": "developer", "content": "Greet the user briefly."})
        await worker.queue_frames([LLMRunFrame()])

    @transport.event_handler("on_client_disconnected")
    async def on_client_disconnected(transport, client):
        logger.info("Client disconnected")
        await runner.cancel()

    await runner.run()


if __name__ == "__main__":
    from pipecat.runner.run import main

    main()
