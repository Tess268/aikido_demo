from flask_sqlalchemy import SQLAlchemy
from datetime import datetime

db = SQLAlchemy()

class Track(db.Model):
    __tablename__ = "tracks"

    track_id = db.Column(db.Integer, primary_key=True)
    capacity = db.Column(db.Integer, nullable=False, default=1)
    current_load = db.Column(db.Integer, nullable=False, default=0)

class TrackAssignment(db.Model):
    __tablename__ = "track_assignments"

    id = db.Column(db.Integer, primary_key=True)
    wagon_id = db.Column(db.Integer, unique=True, nullable=False)
    track_id = db.Column(db.Integer, db.ForeignKey("tracks.track_id"), nullable=False)
    damage_type = db.Column(db.String, nullable=False)
    assigned_at = db.Column(db.DateTime, default=datetime.utcnow)
    status = db.Column(db.String, default="assigned")
