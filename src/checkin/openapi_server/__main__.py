#!/usr/bin/env python3

import threading
from openapi_server import consumer
import connexion
import os

from openapi_server import encoder
from openapi_server.db_models import db, Wagon
from openapi_server.extensions import cache

def main():
    app_connexion = connexion.App(__name__, specification_dir='./openapi/')
    flask_app = app_connexion.app

    flask_app.config['SQLALCHEMY_DATABASE_URI']= os.getenv(
    "DATABASE_PATH",
    "sqlite:////usr/src/app/data/checkin.db"
) #= 'sqlite:///checkin.db'
    flask_app.config['SQLALCHEMY_TRACK_MODIFICATIONS'] = False
    flask_app.config['SQLALCHEMY_ENGINE_OPTIONS'] = {
        "pool_size": 10,          # pattern bulkheads: Separating downstream calls - connection pools
        "max_overflow": 5,      
        "pool_timeout": 30,       
        "pool_recycle": 1800,     
        "connect_args": {"timeout": 5} # pattern timeout
    }

    
    flask_app.config["CACHE_TYPE"] = "SimpleCache"
    flask_app.config["CACHE_DEFAULT_TIMEOUT"] = 60
    cache.init_app(flask_app) 

    db.init_app(flask_app)
    with flask_app.app_context():
            db.create_all()

    flask_app.json_encoder = encoder.JSONEncoder  

    app_connexion.add_api('openapi.yaml',
                          arguments={'title': 'Check-in Service API'},
                          pythonic_params=True)

    threading.Thread(
        target=consumer.start_consumer, 
        args=(flask_app,), 
        daemon=True
    ).start()
    app_connexion.run(port=8080)


if __name__ == '__main__':
    main()
