#!/usr/bin/env python3

import os
import connexion
from flask import Flask

from openapi_server import encoder
from openapi_server.db_models import db
from openapi_server.consumer import start_consumer


def main():
    # Connexion app + OpenAPI
    print("[TrackAssignment][MAIN] Starting TrackAssignment service...")
    app_connexion = connexion.App(__name__, specification_dir="./openapi/")

    # Flask-app object
    flask_app: Flask = app_connexion.app

    # DATABASE CONFIG
    flask_app.config["SQLALCHEMY_DATABASE_URI"] = os.getenv(
        "DATABASE_URL",
        "sqlite:///trackassignment.db",  # DB-bestand in deze map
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
        arguments={"title": "Track Assignment Service API"},
        pythonic_params=True,
    )
    # kafka consumer    
    start_consumer(flask_app)
    print("[TrackAssignment][MAIN] Starting Flask/Connexion on 0.0.0.0:8080 ...")

    # Server starten
    app_connexion.run(port=8080, host="0.0.0.0")


if __name__ == "__main__":
    main()
