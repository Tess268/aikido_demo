from flask_sqlalchemy import SQLAlchemy

db = SQLAlchemy()

class Subscription(db.Model):
    __tablename__ = "subscriptions"

    subscription_id = db.Column(db.Integer, primary_key=True, autoincrement=True)
    subscriber = db.Column(db.String(255), nullable=False)
    event_type = db.Column(db.String(255), nullable=False)
    channel = db.Column(db.String(50), nullable=False)
    endpoint = db.Column(db.String(255), nullable=True)

class Notification(db.Model):
    __tablename__ = "notifications"

    notification_id = db.Column(db.Integer, primary_key=True, autoincrement=True)
    recipient = db.Column(db.String(255), nullable=False)
    message = db.Column(db.Text, nullable=False)
    channel = db.Column(db.String(50), nullable=False)
    status = db.Column(db.String(50), default="queued")
