import connexion
from typing import Dict
from typing import Tuple
from typing import Union
from typing import List

from openapi_server.models.notification_request import NotificationRequest  # noqa: E501
from openapi_server.models.notification_response import NotificationResponse  # noqa: E501
from openapi_server.models.subscription import Subscription  # noqa: E501
from openapi_server.models.subscription_request import SubscriptionRequest  # noqa: E501
from openapi_server import util
from openapi_server.db_models import db, Notification, Subscription as SubscriptionDB
from openapi_server.producer import send_notification_result, send_subscription_created


def notifications_post(body):  # noqa: E501
    """Send a notification to a user or service

     # noqa: E501

    :param notification_request: 
    :type notification_request: dict | bytes

    :rtype: Union[NotificationResponse, Tuple[NotificationResponse, int], Tuple[NotificationResponse, int, Dict[str, str]]
    """
    notification_request = body
    if connexion.request.is_json:
        notification_request = NotificationRequest.from_dict(connexion.request.get_json())  # noqa: E501
    
    if not notification_request.recipient or not notification_request.message or not notification_request.channel:
        return {"error": "Missing required fields"}, 400
    
    notif = Notification(
        recipient=notification_request.recipient,
        message=notification_request.message,
        channel=notification_request.channel,
        status="queued"
    )
    db.session.add(notif)
    db.session.commit()

    send_notification_result(notification_id=str(notif.notification_id), status=notif.status)

    return NotificationResponse(notification_id=notif.notification_id, status=notif.status), 202


def subscriptions_get():  # noqa: E501
    """List all active subscriptions

     # noqa: E501


    :rtype: Union[List[Subscription], Tuple[List[Subscription], int], Tuple[List[Subscription], int, Dict[str, str]]
    """
    subs = SubscriptionDB.query.all()
    result = [
        Subscription(
            subscription_id=sub.subscription_id,
            subscriber=sub.subscriber,
            event_type=sub.event_type,
            channel=sub.channel,
            endpoint=sub.endpoint
        )
        for sub in subs
    ]

    return result, 200


def subscriptions_post(body):  # noqa: E501
    """Subscribe a user or service to specific event types

     # noqa: E501

    :param subscription_request: 
    :type subscription_request: dict | bytes

    :rtype: Union[Subscription, Tuple[Subscription, int], Tuple[Subscription, int, Dict[str, str]]
    """
    subscription_request = body
    if connexion.request.is_json:
        subscription_request = SubscriptionRequest.from_dict(connexion.request.get_json())  # noqa: E501
    
    if not subscription_request.subscriber or not subscription_request.event_type or not subscription_request.channel:
        return {"error": "Missing required fields"}, 400

    sub = SubscriptionDB(
        subscriber=subscription_request.subscriber,
        event_type=subscription_request.event_type,
        channel=subscription_request.channel,
        endpoint=subscription_request.endpoint
    )
    db.session.add(sub)
    db.session.commit()

    send_subscription_created(
        subscription_id=str(sub.subscription_id),
        subscriber=sub.subscriber,
        event_type=sub.event_type,
        channel=sub.channel,
        endpoint=sub.endpoint
    )

    # Bouw API‑response
    return Subscription(
        subscription_id=str(sub.subscription_id),
        subscriber=sub.subscriber,
        event_type=sub.event_type,
        channel=sub.channel,
        endpoint=sub.endpoint
    ), 201
