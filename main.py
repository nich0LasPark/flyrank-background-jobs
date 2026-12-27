import datetime
import logging

from fastapi import FastAPI
import inngest
import inngest.fast_api

logger = logging.getLogger("uvicorn")

inngest_client = inngest.Inngest(
    app_id="report-api",
    is_production=False,
    logger=logger,
)


@inngest_client.create_function(
    fn_id="say-hello",
    trigger=inngest.TriggerEvent(event="test/hello"),
)
async def say_hello(ctx: inngest.Context) -> str:
    await ctx.step.sleep("wait-five-seconds", datetime.timedelta(seconds=5))
    return "Hello from the background!"


app = FastAPI(title="Background Report API", version="1.0")


@app.get("/health")
def health_check():
    return {"status": "ok"}


inngest.fast_api.serve(
    app,
    inngest_client,
    [say_hello],
)
