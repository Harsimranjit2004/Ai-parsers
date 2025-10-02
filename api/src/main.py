# src/main.py
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from .config.settings import settings
from .api.routes.health import router as health_router
from .api.routes.documents import router as documents_router
app = FastAPI(
    title=settings.APP_NAME,
    version=settings.APP_VERSION,
    debug=settings.DEBUG
)
app.add_middleware(
    CORSMiddleware,
    allow_origins=[
       "*" 
    ],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# src/main.py (extend)
from .api.routes.clients import router as clients_router
from .api.routes.statements import router as statements_router

app.include_router(clients_router, tags=["clients"])
app.include_router(statements_router, tags=["statements"])

# Register routes
app.include_router(health_router, tags=["system"])
app.include_router(documents_router, tags=["documents"])   
@app.get("/")
def root():
    return {"message": f"{settings.APP_NAME} is running", "version": settings.APP_VERSION}
