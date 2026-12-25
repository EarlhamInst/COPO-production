import re
import tempfile
from html import escape
from pathlib import Path

from django.conf import settings
from django.urls import reverse
from django_tools.middlewares import threadlocal as ThreadLocal

from common.utils.copo_email import CopoEmail
from common.utils.logger import Logger

from .constants import PROFILE_SAPIO_PROJECT_ID, PROFILE_TITLE

logger = Logger()


class Email:
    def __init__(self):
        self.skipped_emails = []
        self.failed_emails = []

    def notify_shared_profile_to_non_existent_user(self, profile, user_email_token):
        subj = 'COPO Profile Shared with You'
        uri = self._get_uri()

        if profile and user_email_token:
            for token, email in user_email_token.items():
                msg = f'''
                <p>A COPO profile entitled '{profile.get(PROFILE_TITLE, "")}' has been shared with you. 
                Please use the link below to create your COPO account and access the profile.</p>
                <p><a href='{uri}{reverse("copo:join_shared_profile", kwargs={"profile_id":str(profile["_id"]), "token":token})}'>Create an account on COPO</a></p>
                <br><br>
                <p>Best regards,</p>
                <p>Collaborative OPen Omics (COPO) Project Team</p>
                '''
                self._send(profile, email, subj, msg)

    def notify_shared_profile_to_existing_user(self, profile, users):
        subj = 'COPO Profile Shared with You'
        # uri = self._get_uri()

        if profile and users:
            for user in users:
                msg = f'''
                <p>Dear {user['first_name']},</p>
                <p>A COPO profile entitled '{profile.get(PROFILE_TITLE, '')}' has been shared with you. 
                Please log in to your COPO account to access the profile.</p>
                <br><br>
                <p>Best regards,</p>
                <p>Collaborative OPen Omics (COPO) Project Team</p>
                '''
                self._send(profile, user['email'], subj, msg)

    def notify_lims_manifest_submitted(
        self,
        profile,
        batch_name,
        study_id,
        sample_count,
        result,
        manifest=None,
        manifest_file_name=None,
    ):
        recipient = settings.EDP_PROJECT_TEAM_EMAIL
        if not recipient:
            return

        project_id = profile.get(PROFILE_SAPIO_PROJECT_ID, '')
        subj = f'LIMS manifest submitted to Sapio project {project_id}'
        rows = [
            ('COPO profile', profile.get(PROFILE_TITLE, '')),
            ('Sapio project', project_id),
            ('Batch of samples', batch_name),
            ('Study ID', study_id),
            ('Samples in the manifest', sample_count),
            ('Submitted by', self._get_submitter()),
        ]
        skipped_samples = result.get('skipped_samples') or []
        if skipped_samples:
            rows.append(
                ('Samples not found in Sapio (not updated)', ', '.join(skipped_samples))
            )
        table = ''.join(
            f"<tr><th style='text-align:left;padding-right:12px'>{escape(label)}</th>"
            f"<td>{escape(str(value))}</td></tr>"
            for label, value in rows
        )
        msg = f'''
            <p>Dear Project Management team,</p>
            <br>
            <p>A laboratory information management system (LIMS) manifest has been submitted 
            from the Collaborative OPen Omics (COPO) platform to Sapio. Please find the attached 
            manifest for your reference.</p>
            <table>{table}</table>
            <br><br>
            <p>Best regards,</p>
            <p>Collaborative OPen Omics (COPO) Project Team</p>
        '''

        if not manifest:
            self._send(profile, recipient, subj, msg)
            return

        # The manifest is attached under its file name so, it is written to
        # a temporary directory that is removed once the email has been sent
        with tempfile.TemporaryDirectory() as directory:
            attachment_path = Path(directory) / (
                manifest_file_name or f'lims_manifest_{study_id}.xlsx'
            )
            attachment_path.write_bytes(manifest)
            self._send(
                profile, recipient, subj, msg, attachment_path=str(attachment_path)
            )

    def _get_submitter(self):
        request = ThreadLocal.get_current_request()
        user = getattr(request, 'user', None)
        if not user or not getattr(user, 'is_authenticated', False):
            return ''
        name = f'{user.first_name} {user.last_name}'.strip()
        return f'{name} ({user.email})' if name else user.email

    def _send(self, profile, email, subj, msg, attachment_path=None):
        try:
            sent = CopoEmail().send(
                to=[email],
                sub=subj,
                content=msg,
                html=True,
                attachment_path=attachment_path,
                profile=profile,
            )
        except Exception as error:
            logger.exception(error)
            logger.error(f"Failed to send the email '{subj}' to {email}")
            self.failed_emails.append(email)
            return

        if not sent:
            self.skipped_emails.append(email)

    def _get_uri(self):
        uri = ThreadLocal.get_current_request().build_absolute_uri('/')
        if uri.endswith('/'):
            uri = uri[:-1]
        return uri
