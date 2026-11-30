import logging
import os
from contextlib import asynccontextmanager

import aioboto3
from dask.distributed import Client, LocalCluster
from fastapi import FastAPI, Request
from fastapi.exception_handlers import (
    request_validation_exception_handler,
)
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse
from pyinstrument import Profiler

from mcp_server.application import McpApplication

from .authentication import ResourceWatchAdminOnly, get_authenticator
from .domain.compute_engines.dask_client_router import DaskClientRouter
from .request_size_limit import RequestSizeLimit
from .routers import aois, custom_aois, data_catalog, land_change

ANALYSES_TABLE_NAME = os.environ.get("ANALYSES_TABLE_NAME")

mcp_application = McpApplication(
    base_url=os.environ.get("ANALYTICS_API_BASE_URL", "http://localhost:8000"),
    # Kept under the load balancer's 60 s idle timeout; slower analyses come
    # back pending with a link to check later.
    max_wait_seconds=float(os.environ.get("MCP_MAX_WAIT_SECONDS", 45)),
)


# Configure logging
def setup_logging():
    log_level = os.getenv("LOG_LEVEL", "DEBUG").upper()
    log_format = "%(asctime)s - %(name)s - %(levelname)s - %(message)s"

    # Basic configuration with StreamHandler (ECS captures stdout/stderr)
    logging.basicConfig(
        level=log_level, format=log_format, handlers=[logging.StreamHandler()]
    )

    if (
        os.getenv("LOG_FORMAT", "JSON").upper() == "JSON"
    ):  # set LOG_FORMAT to "TEXT" for default logging
        from pythonjsonlogger.json import JsonFormatter

        logging.getLogger("uvicorn").handlers.clear()
        logging.getLogger("uvicorn.access").handlers.clear()
        logging.getLogger("uvicorn.error").handlers.clear()

        json_handler = logging.StreamHandler()
        formatter = JsonFormatter(fmt="%(asctime)s %(name)s %(levelname)s %(message)s")
        json_handler.setFormatter(formatter)
        logging.root.handlers = [json_handler]
        logging.getLogger("uvicorn.access").handlers = [json_handler]


# Initialize logging
setup_logging()


@asynccontextmanager
async def lifespan(app: FastAPI):
    local_cluster = None
    local_client = None
    remote_client = None

    # we have one uvicorn worker so using the remaining cpus for the local dask cluster
    local_n_workers = int(os.environ.get("LOCAL_DASK_WORKERS", 7))

    # Create a local in-process cluster when LOCAL_DASK_WORKERS > 0.
    # Tests set this to 0 and provide a shared cluster via
    # DASK_SCHEDULER_ADDRESS instead.
    if local_n_workers > 0:
        local_threads = int(os.environ.get("LOCAL_DASK_THREADS_PER_WORKER", 1))
        local_cluster = await LocalCluster(
            n_workers=local_n_workers,
            threads_per_worker=local_threads,
            asynchronous=True,
        )
        local_client = await Client(local_cluster, asynchronous=True)

    # Connect to an external scheduler when available (prod / tests).
    scheduler_addr = os.getenv("DASK_SCHEDULER_ADDRESS")
    if scheduler_addr:
        remote_client = await Client(scheduler_addr, asynchronous=True)

    # Ensure that at least one Dask client is available.
    # This prevents downstream attribute errors when both LOCAL_DASK_WORKERS=0
    # and DASK_SCHEDULER_ADDRESS is not set.
    if not (local_client or remote_client):
        raise RuntimeError(
            "Dask client configuration error: neither a local client nor a remote "
            "client could be created. Set LOCAL_DASK_WORKERS > 0 to start a local "
            "cluster, or provide DASK_SCHEDULER_ADDRESS to use a remote scheduler."
        )

    app.state.dask_client_router = DaskClientRouter(
        local_client=local_client or remote_client,
        remote_client=remote_client or local_client,
    )

    # Expose a single client for routers that don't use the router yet.
    app.state.dask_client = remote_client or local_client

    # Create an AWS Session and connections to DyamoDb and S3
    session = aioboto3.Session()
    async with session.client("s3", region_name="us-east-1") as s3_client:
        async with session.resource("dynamodb", region_name="us-east-1") as dynamo:
            app.state.dynamodb_table = await dynamo.Table(ANALYSES_TABLE_NAME)
            app.state.s3_client = s3_client
            async with mcp_application.running():
                yield


app = FastAPI(lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
    expose_headers=["Retry-After"],
)


@app.exception_handler(RequestValidationError)
async def validation_exception_handler(request: Request, exc: RequestValidationError):
    logging.warning(
        {
            "event": "request_validation_failure",
            "severity": "medium",
            "validation_inputs": exc.body,
            "validation_message": exc.errors(),
        }
    )
    return await request_validation_exception_handler(request, exc)


@app.middleware("http")
async def profile_request(request: Request, call_next):
    if request.headers.get("X-Profile") == "1":
        profiler = Profiler(async_mode="enabled")
        profiler.start()
        try:
            await call_next(request)
        finally:
            profiler.stop()
        return HTMLResponse(profiler.output_html())
    return await call_next(request)


app.include_router(land_change.router)
app.include_router(custom_aois.router)
# Custom AOI writes are held in memory while parsed. The limit fits the largest
# area project-zeno accepts: a shapefile of up to 200 MB uncompressed, as GeoJSON.
app.add_middleware(
    RequestSizeLimit, max_bytes=250 * 2**20, path_prefix="/v0/custom_aois"
)
app.include_router(aois.router)
app.include_router(data_catalog.router)
app.mount("/mcp", ResourceWatchAdminOnly(mcp_application, get_authenticator()))


@app.get("/")
def read_root():
    return {"message": "Hello from FastAPI!"}
