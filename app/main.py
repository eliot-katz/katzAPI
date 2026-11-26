
from fastapi import FastAPI

app = FastAPI(
    title="Katz API",
    description="",
    version="1.0.0"
)


@app.get("/")
def root():
    return {"message": "Hello World"}


@app.get("/health")
def health_check():
    return {"status": "healthy"}


@app.get("/users/{user_id}")
def get_user(user_id: int):
    return {
        "user_id": user_id,
        "message": f"User {user_id} requested"
    }
