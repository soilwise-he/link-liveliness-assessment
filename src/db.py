import os
import logging
from urllib.parse import quote
import asyncpg
from databases import Database
from fastapi import HTTPException

# The database is optional. Without POSTGRES_HOST the report endpoints are not
# registered. With POSTGRES_HOST set but the database unreachable, the API still
# starts; report endpoints return 503 (no reconnect: restart once the database is up).
DB_ENABLED = bool(os.environ.get('POSTGRES_HOST'))

# user and password are percent-encoded so characters like '#', '?', '@' or ':' don't break URL parsing
DATABASE_URL = f"postgresql://{quote(os.environ.get('POSTGRES_USER', ''), safe='')}:{quote(os.environ.get('POSTGRES_PASSWORD', ''), safe='')}@{os.environ.get('POSTGRES_HOST')}:{os.environ.get('POSTGRES_PORT')}/{os.environ.get('POSTGRES_DB')}"

database = Database(DATABASE_URL)
# Every query names its tables as {schema}.<table>, so no search_path is needed
schema = os.environ.get("POSTGRES_SCHEMA") or 'public'

async def connect():
    """Connect once at startup. Never raises: without a database the API keeps running."""
    try:
        await database.connect()
        logging.info("Database connected")
    except Exception as e:
        logging.warning(f"Database not available, running without it: {e}")

async def disconnect():
    if database.is_connected:
        try:
            await database.disconnect()
        except Exception as e:
            logging.warning(f"Database disconnection failed: {e}")

def ensure_connected():
    """503 if the database was not available at startup."""
    if not database.is_connected:
        raise HTTPException(status_code=503, detail="Database unavailable")

def status() -> str:
    if not DB_ENABLED:
        return "disabled"
    return "connected" if database.is_connected else "unavailable"

# Helper function to execute SQL query and fetch results
async def fetch_data(query: str, values: dict = {}):
    ensure_connected()
    try:
        return await database.fetch_all(query=query, values=values)
    except asyncpg.exceptions.UndefinedTableError:
        logging.error("The specified table does not exist", exc_info=True)
        raise HTTPException(status_code=500, detail="The specified table does not exist")
    except Exception as e:
        logging.error(f"Database query failed: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail="Database query failed")
