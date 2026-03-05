from flask_sqlalchemy import SQLAlchemy
from datetime import datetime

db = SQLAlchemy()

class Repair(db.Model):
    __tablename__ = "Repairs"
    repair_id = db.Column(db.Integer, primary_key=True, autoincrement=True)
    technician_id = db.Column(db.Integer, db.ForeignKey("Technicians.technician_id"), nullable=False)
    wagon_id = db.Column(db.Integer, nullable=False)
    track_id = db.Column(db.Integer, nullable=False)
    start_time = db.Column(db.DateTime, nullable=True)
    estimated_duration = db.Column(db.Integer, nullable=True)

class Technician(db.Model):
    __tablename__ = "Technicians"

    technician_id = db.Column(db.Integer, primary_key=True, autoincrement=True)
    name = db.Column(db.String, nullable=False)
    firstname = db.Column(db.String, nullable=False)
    available = db.Column(db.Boolean, default=True)


