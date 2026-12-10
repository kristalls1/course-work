from flask import Flask
from config import Config
from .db import Database

def create_app():
    app = Flask(__name__)
    app.config.from_object(Config)
    app.db = Database(app.config)
    from .routes import bp
    app.register_blueprint(bp)
    return app
