import uvicorn

from src.config import Settings
from src.main import create_app


def main() -> None:
    settings = Settings.load()
    uvicorn.run(create_app(settings), host=settings.host, port=settings.port, proxy_headers=True)


if __name__ == "__main__":
    main()
