import os

# Release tag of the running image, set at build time (see Dockerfile).
APP_VERSION = os.getenv("APP_VERSION", "dev")


async def health_check() -> dict:
    """Return the current liveness status and the running version of the service."""
    return {"status": "healthy", "version": APP_VERSION}
