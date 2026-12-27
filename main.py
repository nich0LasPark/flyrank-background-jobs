import datetime
import logging
from typing import Optional
import uuid

from fastapi import FastAPI
from fastapi.responses import JSONResponse
import inngest
import inngest.fast_api
from pydantic import BaseModel

logger = logging.getLogger("uvicorn")

inngest_client = inngest.Inngest(
    app_id="report-api",
    is_production=False,
    logger=logger,
)

reports: dict[str, dict] = {}


class ReportRequest(BaseModel):
    topic: Optional[str] = None


@inngest_client.create_function(
    fn_id="say-hello",
    trigger=inngest.TriggerEvent(event="test/hello"),
)
async def say_hello(ctx: inngest.Context) -> str:
    await ctx.step.sleep("wait-five-seconds", datetime.timedelta(seconds=5))
    return "Hello from the background!"


@inngest_client.create_function(
    fn_id="make-report",
    trigger=inngest.TriggerEvent(event="report/requested"),
)
async def make_report(ctx: inngest.Context) -> dict:
    report_id = str(ctx.event.data["id"])
    topic = str(ctx.event.data["topic"])

    await ctx.step.sleep("do-the-slow-work", datetime.timedelta(seconds=8))

    def _build_report() -> dict:
        completed_at = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        result_text = (
            f"Background report for '{topic}': generated asynchronously after 8s simulated work "
            f"at {completed_at}."
        )
        record = reports.get(report_id, {"id": report_id, "topic": topic})
        record["status"] = "done"
        record["result"] = result_text
        record["completed_at"] = completed_at
        reports[report_id] = record
        return record

    return await ctx.step.run("build-report", _build_report)


app = FastAPI(title="Background Report API", version="1.0")


@app.get("/health")
def health_check():
    return {"status": "ok"}


@app.post("/reports", status_code=202)
async def request_report(payload: ReportRequest):
    report_id = str(uuid.uuid4())
    topic = (payload.topic or "").strip()
    reports[report_id] = {
        "id": report_id,
        "topic": topic,
        "status": "pending",
        "result": None,
    }
    await inngest_client.send(
        inngest.Event(
            name="report/requested",
            data={"id": report_id, "topic": topic},
        )
    )
    return {"id": report_id, "status": "pending"}


@app.get("/reports/{report_id}")
def get_report(report_id: str):
    report = reports.get(report_id)
    if report is None:
        return JSONResponse(status_code=404, content={"error": f"Report {report_id} not found"})
    return report


inngest.fast_api.serve(
    app,
    inngest_client,
    [say_hello, make_report],
)
