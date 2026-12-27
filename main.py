import datetime
import logging
from pathlib import Path
from typing import Optional
import uuid

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
import inngest
import inngest.fast_api
from pydantic import BaseModel

logger = logging.getLogger("uvicorn")
OUTBOX_DIR = Path(__file__).resolve().parent / "outbox"

inngest_client = inngest.Inngest(
    app_id="report-api",
    is_production=False,
    logger=logger,
)

reports: dict[str, dict] = {}


class ReportRequest(BaseModel):
    topic: Optional[str] = None


async def on_report_failure(ctx: inngest.Context) -> None:
    original_event = ctx.event.data.get("event", {})
    original_data = original_event.get("data", {})
    report_id = original_data.get("id")
    error_info = ctx.event.data.get("error", {})
    if report_id and report_id in reports:
        reports[report_id]["status"] = "failed"
        reports[report_id]["error"] = error_info.get("message", "Job failed after retries")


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
    retries=2,
    on_failure=on_report_failure,
)
async def make_report(ctx: inngest.Context) -> dict:
    report_id = str(ctx.event.data["id"])
    topic = str(ctx.event.data["topic"])

    existing = reports.get(report_id)
    if existing and existing.get("status") == "done":
        return existing

    await ctx.step.sleep("do-the-slow-work", datetime.timedelta(seconds=8))

    def _build_report() -> dict:
        if topic.lower() == "fail":
            raise RuntimeError("The report oven is broken!")

        current = reports.get(report_id)
        if current and current.get("status") == "done":
            return current

        completed_at = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        result_text = (
            f"Background report for '{topic}': generated asynchronously after 8s simulated work "
            f"at {completed_at}."
        )
        OUTBOX_DIR.mkdir(parents=True, exist_ok=True)
        outbox_path = OUTBOX_DIR / f"{report_id}.txt"
        outbox_path.write_text(result_text + "\n", encoding="utf-8")

        record = current or {"id": report_id, "topic": topic}
        record["status"] = "done"
        record["result"] = result_text
        record["outbox_file"] = f"outbox/{report_id}.txt"
        record["completed_at"] = completed_at
        reports[report_id] = record
        return record

    return await ctx.step.run("build-report", _build_report)


@inngest_client.create_function(
    fn_id="heartbeat",
    trigger=inngest.TriggerCron(cron="* * * * *"),
)
async def heartbeat(ctx: inngest.Context) -> dict:
    def _summarize() -> dict:
        counts = {"pending": 0, "done": 0, "failed": 0}
        for rec in reports.values():
            status = rec.get("status", "pending")
            if status in counts:
                counts[status] += 1
        summary = (
            f"[heartbeat] pending={counts['pending']} "
            f"done={counts['done']} failed={counts['failed']}"
        )
        logger.info(summary)
        print(summary, flush=True)
        return {"summary": summary, **counts}

    return await ctx.step.run("log-summary", _summarize)


app = FastAPI(title="Background Report API", version="1.0")


@app.exception_handler(RequestValidationError)
async def validation_exception_handler(_request: Request, exc: RequestValidationError):
    first_error = exc.errors()[0] if exc.errors() else {"msg": "Invalid request"}
    return JSONResponse(status_code=400, content={"error": first_error.get("msg", "Invalid input")})


@app.get("/health")
def health_check():
    return {"status": "ok"}


@app.get("/reports")
def list_reports():
    return list(reports.values())


@app.post("/reports", status_code=202)
async def request_report(payload: ReportRequest):
    if payload.topic is None or not payload.topic.strip():
        return JSONResponse(
            status_code=400,
            content={"error": "Field 'topic' is required and cannot be empty"},
        )

    report_id = str(uuid.uuid4())
    topic = payload.topic.strip()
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
    [say_hello, make_report, heartbeat],
)
