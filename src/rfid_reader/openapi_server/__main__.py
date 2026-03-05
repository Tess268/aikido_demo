#!/usr/bin/env python3

import connexion
import os
import time
import threading

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.exc import OperationalError

from openapi_server import encoder
from .models.db_models import Base
from .consumer import start_consumer


def main():
    DATABASE_URL = os.getenv(
        "DATABASE_URL",
        "postgresql://postgres:postgres@rfid-reader-db:5432/rfid_reader_db"
    )
    for _ in range(10):
        try:
            engine = create_engine(DATABASE_URL)
            with engine.connect():
                print("Database is ready!")
            break
        except OperationalError:
            print("DB not ready, retrying in 2s...")
            time.sleep(2)
    else:
        raise RuntimeError("Database is not available")
    Base.metadata.create_all(engine)

    app = connexion.App(__name__, specification_dir='./openapi/')
    app.app.json_encoder = encoder.JSONEncoder
    app.add_api('openapi.yaml',
                arguments={'title': 'RFID Reader Service API'},
                pythonic_params=True)
    
    print("Starting RFID Kafka consumer thread...")
    t = threading.Thread(target=start_consumer, daemon=True)
    t.start()

    app.run(port=8080, host='0.0.0.0')


if __name__ == '__main__':
    main()
