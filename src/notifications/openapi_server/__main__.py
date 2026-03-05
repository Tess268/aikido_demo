#!/usr/bin/env python3

import connexion
import threading
from openapi_server.consumer import start_consumer

from openapi_server import encoder
from openapi_server.db_models import db

def run_consumer_with_context(flask_app):
    with flask_app.app_context():
        start_consumer()

def main():
    app = connexion.App(__name__, specification_dir='./openapi/')
    app.app.json_encoder = encoder.JSONEncoder
    app.add_api('openapi.yaml',
                arguments={'title': 'Notification Service API'},
                pythonic_params=True)
    
    flask_app = app.app
    flask_app.config['SQLALCHEMY_DATABASE_URI'] = 'sqlite:////usr/src/app/notifications.db'
    flask_app.config['SQLALCHEMY_TRACK_MODIFICATIONS'] = False

    db.init_app(flask_app)

    with flask_app.app_context():
        db.create_all()

    print("[Main] Start Kafka consumer thread...")
    
    
    consumer_thread = threading.Thread(target=run_consumer_with_context, args=(flask_app,), daemon=True)
    consumer_thread.start()
    app.run(port=8080)

if __name__ == '__main__':
    main()
