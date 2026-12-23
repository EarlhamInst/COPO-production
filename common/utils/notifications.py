from channels.layers import get_channel_layer

from .channels import send_to_group

# --- Front-end notifications ---


def notify_status_change(profile_id=str(), submission_id=str()):
    """
    this function notifies the client agent of potential change to submission status for the target record
    :param profile_id:
    :param submission_id:
    :return:
    """

    if submission_id and profile_id:
        event = dict(type='submission_status')
        event["submission_id"] = submission_id

        group_name = 'submission_status_%s' % profile_id

        channel_layer = get_channel_layer()
        send_to_group(channel_layer, group_name, event)

    return True


def notify_sample_status(
    profile_id=str(), action="message", msg=str(), data={}, html_id=""
):
    """
    function notifies client changes in Sample creation status
    :param profile_id:
    :param action:
    :param msg:
    :return:
    """
    # type points to the object type which will be passed to the socket and is a method defined in consumer.py
    group_name = 'sample_status_%s' % profile_id
    event = {
        "type": "msg",
        "action": action,
        "message": msg,
        "data": data,
        "html_id": html_id,
    }
    channel_layer = get_channel_layer()
    send_to_group(channel_layer, group_name, event)
    return True


def notify_frontend(
    action="message",
    msg=str(),
    data={},
    html_id="",
    max_ellipsis_length=3,
    profile_id="",
    group_name='dtol_status',
):
    """
    function notifies client changes in Sample creation status
    :param profile_id:
    :param action:
    :param msg:
    :param max_ellipsis_length: number of dots that the page animates after msg
    :return:
    """
    # type points to the object type which will be passed to the socket and is a method defined in consumer.py
    event = {
        "type": "msg",
        "action": action,
        "message": msg,
        "data": data,
        "html_id": html_id,
        "max_ellipsis_length": max_ellipsis_length,
    }
    channel_layer = get_channel_layer()
    send_to_group(channel_layer, group_name, event)
    return True


def notify_assembly_status(
    action="message", msg=str(), data={}, html_id="", profile_id=""
):
    # type points to the object type which will be passed to the socket and is a method defined in consumer.py
    event = {
        "type": "msg",
        "action": action,
        "message": msg,
        "data": data,
        "html_id": html_id,
    }
    channel_layer = get_channel_layer()
    group_name = 'assembly_status_%s' % data["profile_id"]
    send_to_group(channel_layer, group_name, event)
    return True


def notify_annotation_status(
    action="message", msg=str(), data={}, html_id="", profile_id=""
):
    # type points to the object type which will be passed to the socket and is a method defined in consumer.py
    event = {
        "type": "msg",
        "action": action,
        "message": msg,
        "data": data,
        "html_id": html_id,
    }
    channel_layer = get_channel_layer()
    group_name = 'annotation_status_%s' % data["profile_id"]
    send_to_group(channel_layer, group_name, event)
    return True


def notify_read_status(action="message", msg=str(), data={}, html_id="", profile_id=""):
    # type points to the object type which will be passed to the socket and is a method defined in consumer.py
    event = {
        "type": "msg",
        "action": action,
        "message": msg,
        "data": data,
        "html_id": html_id,
    }
    channel_layer = get_channel_layer()
    group_name = 'read_status_%s' % data["profile_id"]
    send_to_group(channel_layer, group_name, event)
    return True


def notify_tagged_seq_status(
    action="message", msg=str(), data={}, html_id="", profile_id=""
):
    # type points to the object type which will be passed to the socket and is a method defined in consumer.py
    event = {
        "type": "msg",
        "action": action,
        "message": msg,
        "data": data,
        "html_id": html_id,
    }
    channel_layer = get_channel_layer()
    group_name = 'tagged_seq_status_%s' % data["profile_id"]
    send_to_group(channel_layer, group_name, event)
    return True


def notify_ena_object_status(
    action="message", msg=str(), data={}, html_id="", profile_id="", checklist_id=str()
):
    # type points to the object type which will be passed to the socket and is a method defined in consumer.py
    if checklist_id.startswith("ERT"):
        group_name = 'tagged_seq_status_%s' % data["profile_id"]
    else:
        # Considers `if checklist_id.startswith("ERC")`
        group_name = 'read_status_%s' % data["profile_id"]
    event = {
        "type": "msg",
        "action": action,
        "message": msg,
        "data": data,
        "html_id": html_id,
    }
    channel_layer = get_channel_layer()
    send_to_group(channel_layer, group_name, event)
    return True


def notify_singlecell_status(
    action="message", msg=str(), data={}, html_id="", profile_id="", checklist_id=str()
):
    # type points to the object type which will be passed to the socket and is a method defined in consumer.py
    event = {
        "type": "msg",
        "action": action,
        "message": msg,
        "data": data,
        "html_id": html_id,
    }
    channel_layer = get_channel_layer()
    group_name = 'singlecell_status_%s' % data["profile_id"]
    send_to_group(channel_layer, group_name, event)
    return True


def notify_submission_status(action="message", msg=str(), data={}, html_id=""):
    # type points to the object type which will be passed to the socket and is a method defined in consumer.py
    event = {
        "type": "msg",
        "action": action,
        "message": msg,
        "data": data,
        "html_id": html_id,
    }
    channel_layer = get_channel_layer()
    group_name = 'submission_status_%s' % data["profile_id"]
    send_to_group(channel_layer, group_name, event)
    return True


def notify_transfer_status(profile_id=str(), submission_id=str(), status_message=str()):
    """
    function notifies client of ENA file transfer status
    :param profile_id:
    :param submission_id:
    :param status_message:
    :return:
    """

    if submission_id and profile_id:
        event = dict(type='file_transfer_status')
        event["submission_id"] = submission_id
        event["status_message"] = status_message

        group_name = 'submission_status_%s' % profile_id

        channel_layer = get_channel_layer()
        send_to_group(channel_layer, group_name, event)

    return True
