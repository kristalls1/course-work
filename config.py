
import os
from dotenv import load_dotenv

load_dotenv()


class Config:
    SECRET_KEY = os.getenv(
        "SECRET_KEY",
        "change-this-development-key"
    )

    MYSQL_HOST = os.getenv("DB_HOST", "127.0.0.1")
    MYSQL_PORT = int(os.getenv("DB_PORT", "3306"))
    MYSQL_USER = os.getenv("DB_USER", "police_user")
    MYSQL_PASSWORD = os.getenv("DB_PASSWORD", "police_password")
    MYSQL_DATABASE = os.getenv("DB_NAME", "police_db")

    UPLOAD_FOLDER = os.path.join(
        os.path.dirname(__file__),
        "app",
        "static",
        "uploads"
    )

    MAX_CONTENT_LENGTH = 10 * 1024 * 1024
