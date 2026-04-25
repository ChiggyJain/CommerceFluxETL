
from fastapi import FastAPI

# fast api instances
app = FastAPI(title="CommerceFlux API", version="0.1.0")


# health check point
@app.get("/health")
async def health() -> dict:
    return {"status": "ok", "service": "api"}
