
from flask_sqlalchemy import SQLAlchemy

db = SQLAlchemy()

class Wagon(db.Model):
    __tablename__ = 'wagon'
    wagonId = db.Column(db.Integer, primary_key=True, autoincrement=True)
    arrivalTime = db.Column(db.DateTime, nullable=False)
    owner = db.Column(db.String, nullable=False)
    repairType = db.Column(db.String, nullable=False)
    status = db.Column(db.String, default="checked-in")
    trackLocation = db.Column(db.String, nullable=True)
    checkoutTime = db.Column(db.DateTime, nullable=True)
    finalInspectorId = db.Column(db.Integer, nullable=True)
    rfidTag = db.Column(db.String, nullable=True)
    externWagonId = db.Column(db.String, nullable=True)

