import os
import logging
from dotenv import load_dotenv

# Load environment variables from .env file (before importing modules that read them)
load_dotenv()

from fastapi import FastAPI
from fastapi.responses import JSONResponse
from fastapi.exceptions import RequestValidationError
from linkcheck.version import MODULE_VERSION
import db
from routes import extract, check

logger = logging.getLogger(__name__)

rootpath = os.environ.get("ROOTPATH") or "/"

# FastAPI app instance
app = FastAPI(
    title="Linkchecker-Liveness",
    summary="Evaluate the status of URLs from OGC data catalogues",
    root_path=rootpath
)

@app.exception_handler(RequestValidationError)
async def bad_request(request, exc):
    return JSONResponse(status_code=400, content={"error": str(exc.errors())})

@app.get('/health')
async def health_check():
    return {"status": "ok", "database": db.status()}

@app.get('/version')
async def version():
    return {"module_version": MODULE_VERSION}

# Stateless endpoints: always available
app.include_router(extract.router)
app.include_router(check.router)

# Report endpoints: only when a database is configured
if db.DB_ENABLED:
    from routes import reports
    app.include_router(reports.router)
    print(f"DB: postgresql://{os.environ.get('POSTGRES_USER')}:*****@{os.environ.get('POSTGRES_HOST')}:{os.environ.get('POSTGRES_PORT')}/{os.environ.get('POSTGRES_DB')}; Schema: {db.schema}")
else:
    print("No POSTGRES_HOST set: running without database (report endpoints disabled)")

# Start the application: connect if a database is configured and reachable,
# otherwise keep running (the extractor does not need it)
@app.on_event('startup')
async def startup():
    if db.DB_ENABLED:
        await db.connect()   # never raises

@app.on_event('shutdown')
async def shutdown():
    if db.DB_ENABLED:
        await db.disconnect()
