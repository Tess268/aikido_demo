#!/usr/bin/env python3

import threading
import connexion

from openapi_server import encoder
from openapi_server import consumer 

def main():
    app_connexion = connexion.App(__name__, specification_dir='./openapi/')
    flask_app = app_connexion.app


    flask_app.json_encoder = encoder.JSONEncoder  

    app_connexion.add_api('openapi.yaml',
                          arguments={'title': 'Check-in Service API'},
                          pythonic_params=True)

    threading.Thread(target=consumer.start_consumer, daemon=True).start()
    app_connexion.run(port=8080)


if __name__ == '__main__':
    main()
