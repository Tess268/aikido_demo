#!/usr/bin/env python3

import threading
from openapi_server import consumer

import os
import connexion
from flask import Flask

from openapi_server import encoder
from openapi_server.db_models import db



def main():
    # Connexion app + OpenAPI
    app_connexion = connexion.App(__name__, specification_dir="./openapi/")

    # Flask-app object
    flask_app: Flask = app_connexion.app

    # DATABASE CONFIG
    flask_app.config["SQLALCHEMY_DATABASE_URI"] = os.getenv(
        "DATABASE_URL",
        "sqlite:///repairscheduler.db",  # DB-bestand in deze map
    )
    flask_app.config["SQLALCHEMY_TRACK_MODIFICATIONS"] = False

    # DB initialiseren en tabellen aanmaken
    db.init_app(flask_app)
    with flask_app.app_context():
        db.create_all()

    # JSON encoder
    flask_app.json_encoder = encoder.JSONEncoder

    # OpenAPI koppelen
    app_connexion.add_api(
        "openapi.yaml",
        arguments={"title": "Repair Scheduler Service API"},
        pythonic_params=True,
    )


    threading.Thread(
        target=consumer.start_consumer, 
        args=(flask_app,), 
        daemon=True
    ).start()
    app_connexion.run(port=8080)



if __name__ == '__main__':
    main()
