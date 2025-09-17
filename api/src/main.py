# src/main.py
from fastapi import FastAPI
from .config.settings import settings
from .api.routes.health import router as health_router
from .api.routes.documents import router as documents_router
app = FastAPI(
    title=settings.APP_NAME,
    version=settings.APP_VERSION,
    debug=settings.DEBUG
)

# Register routes
app.include_router(health_router, tags=["system"])
app.include_router(documents_router, tags=["documents"])   
@app.get("/")
def root():
    return {"message": f"{settings.APP_NAME} is running", "version": settings.APP_VERSION}
