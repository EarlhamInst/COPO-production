# from asgiref.sync import async_to_sync
import json

from channels.generic.websocket import AsyncWebsocketConsumer, WebsocketConsumer

class SampleConsumer(AsyncWebsocketConsumer):

    async def connect(self):
        self.profile_id = self.scope['url_route']['kwargs']['profile_id']
        self.group_name = 'sample_status_%s' % self.profile_id

        # join group
        await self.channel_layer.group_add(self.group_name, self.channel_name)

        await self.accept()

    async def receive(self, text_data):
        text_data_json = json.loads(text_data)
        message = text_data_json["message"]
        # send message to group
        await self.channel_layer.group_send(
            self.group_name, {'type': 'msg', 'message': message}
        )

    async def msg(self, event):
        # send message to WebSocket
        await self.send(
            text_data=json.dumps(
                {
                    'message': event["message"],
                    'action': event["action"],
                    'html_id': event["html_id"],
                }
            )
        )

    async def disconnect(self, close_code):
        await self.channel_layer.group_discard(self.group_name, self.channel_name)


class DtolConsumer(AsyncWebsocketConsumer):

    async def connect(self):

        self.group_name = 'dtol_status'

        # join group
        await self.channel_layer.group_add(self.group_name, self.channel_name)

        await self.accept()

    async def receive(self, text_data):
        text_data_json = json.loads(text_data)
        message = text_data_json["message"]
        # send message to group
        await self.channel_layer.group_send(
            self.group_name, {'type': 'msg', 'message': message}
        )

    async def msg(self, event):
        # send message to WebSocket
        await self.send(
            text_data=json.dumps(
                {
                    'message': event["message"],
                    'action': event["action"],
                    'max_ellipsis_length': event["max_ellipsis_length"],
                    'html_id': event["html_id"],
                    'data': event["data"],
                }
            )
        )

    async def disconnect(self, close_code):
        await self.channel_layer.group_discard(self.group_name, self.channel_name)


class S3Consumer(AsyncWebsocketConsumer):
    """
    Class to communicate s3 information. To target this, use s3_ as suffix for group name
    notify_frontend(data={"profile_id": profile_id}, msg="", action="info",
                                    html_id="sample_info", group_name=s3_profile_id)

    open a javascript web socket connecting to path('ws/s3_status/<str:uid>', consumers.S3Consumer)
    """

    async def connect(self):
        gn = "s3_" + self.scope['url_route']['kwargs']['uid']
        self.group_name = gn
        # join group
        await self.channel_layer.group_add(self.group_name, self.channel_name)

        await self.accept()

    async def receive(self, text_data):
        text_data_json = json.loads(text_data)
        message = text_data_json["message"]
        # send message to group
        await self.channel_layer.group_send(
            self.group_name, {'type': 'msg', 'message': message}
        )

    async def msg(self, event):
        # send message to WebSocket
        await self.send(
            text_data=json.dumps(
                {
                    'message': event["message"],
                    'action': event["action"],
                    'html_id': event["html_id"],
                    'data': event["data"],
                }
            )
        )

    async def disconnect(self, close_code):
        await self.channel_layer.group_discard(self.group_name, self.channel_name)


class AssemblyConsumer(AsyncWebsocketConsumer):
    """
    Class to communicate assembly information. To target this, use assembly_ as suffix for group name
    notify_frontend(data={"profile_id": profile_id}, msg="", action="info",
                                    html_id="sample_info", group_name=assembly_profile_id)

    open a javascript web socket connecting to path('ws/assembly_status/<str:uid>', consumers.AssemblyConsumer)
    """

    async def connect(self):
        gn = "assembly_status_" + self.scope['url_route']['kwargs']['profile_id']
        self.group_name = gn
        # join group
        await self.channel_layer.group_add(self.group_name, self.channel_name)

        await self.accept()

    async def receive(self, text_data):
        text_data_json = json.loads(text_data)
        message = text_data_json["message"]
        # send message to group
        await self.channel_layer.group_send(
            self.group_name, {'type': 'msg', 'message': message}
        )

    async def msg(self, event):
        # send message to WebSocket
        await self.send(
            text_data=json.dumps(
                {
                    'message': event["message"],
                    'action': event["action"],
                    'html_id': event["html_id"],
                    'data': event["data"],
                }
            )
        )

    async def disconnect(self, close_code):
        await self.channel_layer.group_discard(self.group_name, self.channel_name)


class AnnotationConsumer(AsyncWebsocketConsumer):
    """
    Class to communicate annotation information. To target this, use annotation_ as suffix for group name
    notify_frontend(data={"profile_id": profile_id}, msg="", action="info",
                                    html_id="sample_info", group_name=annotation_profile_id)

    open a javascript web socket connecting to path('ws/annotation_status/<str:uid>', consumers.AnnotationConsumer)
    """

    async def connect(self):
        gn = "annotation_status_" + self.scope['url_route']['kwargs']['profile_id']
        self.group_name = gn
        # join group
        await self.channel_layer.group_add(self.group_name, self.channel_name)

        await self.accept()

    async def receive(self, text_data):
        text_data_json = json.loads(text_data)
        message = text_data_json["message"]
        # send message to group
        await self.channel_layer.group_send(
            self.group_name, {'type': 'msg', 'message': message}
        )

    async def msg(self, event):
        # send message to WebSocket
        await self.send(
            text_data=json.dumps(
                {
                    'message': event["message"],
                    'action': event["action"],
                    'html_id': event["html_id"],
                    'data': event["data"],
                }
            )
        )

    async def disconnect(self, close_code):
        await self.channel_layer.group_discard(self.group_name, self.channel_name)


class ReadConsumer(AsyncWebsocketConsumer):
    """
    Class to communicate s3 information. To target this, use s3_ as suffix for group name
    notify_frontend(data={"profile_id": profile_id}, msg="", action="info",
                                    html_id="sample_info", group_name=s3_profile_id)

    open a javascript web socket connecting to path('ws/read_status/<str:uid>', consumers.ReadConsumer)
    """

    async def connect(self):
        gn = "read_status_" + self.scope['url_route']['kwargs']['uid']
        self.group_name = gn
        # join group
        await self.channel_layer.group_add(self.group_name, self.channel_name)

        await self.accept()

    async def receive(self, text_data):
        text_data_json = json.loads(text_data)
        message = text_data_json["message"]
        # send message to group
        await self.channel_layer.group_send(
            self.group_name, {'type': 'msg', 'message': message}
        )

    async def msg(self, event):
        # send message to WebSocket
        await self.send(
            text_data=json.dumps(
                {
                    'message': event["message"],
                    'action': event["action"],
                    'html_id': event["html_id"],
                    'data': event["data"],
                }
            )
        )

    async def disconnect(self, close_code):
        await self.channel_layer.group_discard(self.group_name, self.channel_name)


class TaggedSeqConsumer(AsyncWebsocketConsumer):
    """
    Class to communicate annotation information. To target this, use annotation_ as suffix for group name
    notify_frontend(data={"profile_id": profile_id}, msg="", action="info",
                                    html_id="sample_info", group_name=annotation_profile_id)

    open a javascript web socket connecting to path('ws/tagged_seq_status/<str:uid>', consumers.TaggedSeqConsumer)
    """

    async def connect(self):
        gn = "tagged_seq_status_" + self.scope['url_route']['kwargs']['uid']
        self.group_name = gn
        # join group
        await self.channel_layer.group_add(self.group_name, self.channel_name)

        await self.accept()

    async def receive(self, text_data):
        text_data_json = json.loads(text_data)
        message = text_data_json["message"]
        # send message to group
        await self.channel_layer.group_send(
            self.group_name, {'type': 'msg', 'message': message}
        )

    async def msg(self, event):
        # send message to WebSocket
        await self.send(
            text_data=json.dumps(
                {
                    'message': event["message"],
                    'action': event["action"],
                    'html_id': event["html_id"],
                    'data': event["data"],
                }
            )
        )

    async def disconnect(self, close_code):
        await self.channel_layer.group_discard(self.group_name, self.channel_name)


class SchemaRecordsConsumer(AsyncWebsocketConsumer):
    """
    Sends the status of schema-based submissions (e.g. single-cell, reads, images
    and LIMS manifests) to the schema pages.
    
    Use `notify_schema_status` in `common/utils/notifications.py` to
    send a message to this consumer.

    The web socket connects to 'ws/schema_records_status/<str:uid>', where `uid`
    is the profile ID
    """

    async def connect(self):
        gn = "schema_records_status_" + self.scope['url_route']['kwargs']['uid']
        self.group_name = gn
        # join group
        await self.channel_layer.group_add(self.group_name, self.channel_name)

        await self.accept()

    async def receive(self, text_data):
        text_data_json = json.loads(text_data)
        message = text_data_json["message"]
        # send message to group
        await self.channel_layer.group_send(
            self.group_name, {'type': 'msg', 'message': message}
        )

    async def msg(self, event):
        # send message to WebSocket
        await self.send(
            text_data=json.dumps(
                {
                    'message': event["message"],
                    'action': event["action"],
                    'html_id': event["html_id"],
                    'data': event["data"],
                }
            )
        )

    async def disconnect(self, close_code):
        await self.channel_layer.group_discard(self.group_name, self.channel_name)


class SubmissionConsumer(AsyncWebsocketConsumer):
    """
    Sends the status of submissions (e.g. samples, data files and schema-based
    submissions) to the pages that show it. Use `notify_submission_status` in
    `common/utils/notifications.py` to send a message to this consumer.

    The web socket connects to 'ws/submission_status/<str:uid>', where `uid`
    is the profile ID
    """

    async def connect(self):
        gn = "submission_status_" + self.scope['url_route']['kwargs']['uid']
        self.group_name = gn
        # join group
        await self.channel_layer.group_add(self.group_name, self.channel_name)

        await self.accept()

    async def receive(self, text_data):
        text_data_json = json.loads(text_data)
        message = text_data_json["message"]
        # send message to group
        await self.channel_layer.group_send(
            self.group_name, {'type': 'msg', 'message': message}
        )

    async def msg(self, event):
        # Forward generic notify_submission_status messages to the browser.
        await self.send(
            text_data=json.dumps(
                {
                    'message': event["message"],
                    'action': event["action"],
                    'html_id': event["html_id"],
                    'data': event["data"],
                }
            )
        )

    async def submission_status(self, event):
        # Forward `submission_status` events to the browser so that the JS
        # `type == 'submission_status'` branch in `copo_submission.js` can trigger
        # `get_submission_information()` and update the table row status.
        await self.send(
            text_data=json.dumps(
                {
                    'type': 'submission_status',
                    'submission_id': event.get('submission_id', ''),
                }
            )
        )

    async def file_transfer_status(self, event):
        # Forward `file_transfer_status` events to the browser so that the JS
        # `type == 'file_transfer_status'` branch can call `get_file_transfer_status()`
        # and log the transfer progress line.
        await self.send(
            text_data=json.dumps(
                {
                    'type': 'file_transfer_status',
                    'submission_id': event.get('submission_id', ''),
                    'status_message': event.get('status_message', ''),
                }
            )
        )

    async def disconnect(self, close_code):
        await self.channel_layer.group_discard(self.group_name, self.channel_name)
