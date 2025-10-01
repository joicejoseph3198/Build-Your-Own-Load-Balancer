from fastapi import FastAPI

app = FastAPI()


@app.get("/health")
async def health():
    return {"status": "OK"}

@app.get("/test")
async def test():
    return {
        "status": "SUCCESS",
        "message": "This request has reached the backend service. Looks like the gateway is working."
    }
