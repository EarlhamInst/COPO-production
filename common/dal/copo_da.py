import os
import re
from datetime import date, datetime, timedelta
from random import choice

import pandas as pd
import pymongo
from bson import ObjectId, regex
from django.conf import settings
from django.contrib.auth.models import User

from common.dal.mongo_util import cursor_to_list
from common.lookup.lookup import DB_TEMPLATES
from common.utils import helpers
from common.utils.logger import logger

from .collections import handle_dict
from .copo_base_da import DAComponent

lg = settings.LOGGER


class Audit(DAComponent):
    def __init__(self, profile_id=None, subcomponent=None):
        super(Audit, self).__init__(profile_id, 'audit', subcomponent)
        self.filter = {'action': 'update', 'collection_name': 'SampleCollection'}
        self.projection = {
            'update_log.updated_by': 0
        }  # Exclude the sensitive field, 'updated_by', field from the projection
        self.doc_included_field_lst = [
            'copo_id',
            'manifest_id',
            'sample_type',
            'RACK_OR_PLATE_ID',
            'TUBE_OR_WELL_ID',
        ]
        self.doc_excluded_field_lst = [
            'biosampleAccession',
            'public_name',
            'SPECIMEN_ID',
            'sraAccession',
        ]

        self.update_log_addtl_fields = [
            *self.doc_included_field_lst,
            *self.doc_excluded_field_lst,
        ]
        self.update_log_addtl_fields.sort()

    def get_sample_info_based_on_audit(self, sample_id_list, documents):
        from .profile_da import Profile
        from .sample_da import Sample

        # Get samples by their IDs
        samples = Sample().get_by_field('_id', sample_id_list)

        if not samples:
            return dict()

        # Map sample ID i.e. '_id' to documents for lookup
        document_map = {doc.get('_id'): doc for doc in documents}

        # Store profile titles per manifest_id to avoid redundant queries
        profile_title_map = {}
        out = {}

        for sample in samples:
            sample_info = {
                field: sample.get(field, str()) for field in self.doc_excluded_field_lst
            }

            # Find the corresponding audit document for this sample
            document = document_map.get(sample.get('_id', ObjectId()), {})

            # Fields in the document but outside the 'update_log' dictionary
            audit_info = {
                field: document.get(field, str())
                for field in self.doc_included_field_lst
                if field in document
            }

            # Merge sample and audit info
            merged_info = sample_info | audit_info

            # Retrieve `manifest_id`, `profile_id` and `copo_id` from the sample
            manifest_id = sample.get('manifest_id', str())
            profile_id = sample.get('profile_id', str())
            copo_id = str(sample.get('_id', ''))  # Ensure copo_id is stored as a string

            # Retrieve or fetch profile title
            if manifest_id:
                if manifest_id not in profile_title_map:
                    if profile_id:
                        profile = Profile().get_record(profile_id)
                        if profile:
                            profile_title_map[manifest_id] = profile.get('title', '')
                        else:
                            logger.error(
                                f'No profile found for ID {profile_id}. Manifest ID is {manifest_id}.'
                            )

            # Get the profile title
            merged_info['copo_profile_title'] = profile_title_map.get(manifest_id, '')

            # Sort the dictionary by key
            sorted_info = {key: merged_info[key] for key in sorted(merged_info)}

            # Use `copo_id` as the key for the output dictionary
            out[copo_id] = sorted_info
        return out

    def get_merged_audit_and_sample_info(self, audits):
        audits_df = pd.DataFrame(
            audits
        )  # Convert the list of dictionaries to a DataFrame

        # Fetch additional audit information based on the sample ID i.e. 'copo_id'
        # and ensure that 'copo_id' has no 'NaN' values before converting to list
        sample_id_list = audits_df['copo_id'].dropna().tolist()

        # Fetch additional audit information based on the sample ID
        audit_addtl_info = self.get_sample_info_based_on_audit(sample_id_list, audits)
        audit_addtl_df = pd.DataFrame.from_dict(audit_addtl_info, orient='index')

        # Merge audits_df with audit_addtl_df on 'copo_id'
        merged_df = audits_df.merge(
            audit_addtl_df,
            left_on='copo_id',  # Use 'copo_id' for merging
            right_index=True,
            how='left',
            suffixes=('_audit', '_sample'),
        )

        return merged_df, audit_addtl_info

    def get_sample_update_audits(self, sample_id_list, updatable_field, project):
        out = []

        if project:
            self.filter['sample_type'] = project

        if sample_id_list:
            self.filter |= {'copo_id': {'$in': sample_id_list}}

        pipeline = [
            {'$match': self.filter},
            {
                '$addFields': {
                    'update_log': (
                        {
                            '$filter': {
                                'input': '$update_log',
                                'as': 'log',
                                'cond': {'$eq': ['$$log.field', updatable_field]},
                            }
                        }
                        if updatable_field
                        else '$update_log'
                    )
                }
            },
            {'$project': self.projection},
        ]

        audits = cursor_to_list(self.get_collection_handle().aggregate(pipeline))

        if not audits:
            return out

        merged_df, audit_addtl_info = self.get_merged_audit_and_sample_info(audits)

        # Iterate over each row in the dataframe that has existing samples
        # and merge the 'update_log' with 'audit_addtl_info'
        out = []
        for _, row in merged_df.iterrows():
            logs = row.get('update_log') or []
            sample_type = row.get('sample_type_audit', '')

            # Fetch the corresponding audit_addtl_info for the row's copo_id
            copo_id = str(row.get('copo_id_audit', ''))
            audit_info = audit_addtl_info.get(copo_id, {})

            # Merge each log entry in the 'update_log_sample' with the corresponding 'audit_info'
            update_log = [
                (
                    log | audit_info
                    if updatable_field and log.get('field', '') == updatable_field
                    else log | audit_info
                )
                for log in logs
            ]

            # If merged data exists, append to the output list
            if update_log:
                out.append({'sample_type': sample_type, 'update_log': update_log})

        # Return the merged output as a list of dictionaries
        return out

    def get_sample_update_audits_field_value_lst(self, value_lst, key):
        out = []

        if value_lst:
            self.filter |= {key: {'$in': value_lst}}

        audits = cursor_to_list(
            self.get_collection_handle().find(self.filter, self.projection)
        )

        if not audits:
            return out

        merged_df, audit_addtl_info = self.get_merged_audit_and_sample_info(audits)

        # Iterate over each row in the dataframe that has existing samples
        # and merge the 'update_log' with 'audit_addtl_info'
        out = []
        for _, row in merged_df.iterrows():
            logs = row.get('update_log') or []
            sample_type = row.get('sample_type_audit', '')

            # Fetch the corresponding audit_addtl_info for the row's copo_id
            copo_id = str(row.get('copo_id_audit', ''))
            audit_info = audit_addtl_info.get(copo_id, {})

            # Merge each log entry in the 'update_log_sample' with the corresponding 'audit_info'
            update_log = [log | audit_info for log in logs]

            if update_log:
                out.append({'sample_type': sample_type, 'update_log': update_log})
        return out

    def get_sample_update_audits_by_field_and_value(self, field, value):
        from .sample_da import Sample

        out = []

        # Fields in the document but outside the 'update_log' dictionary
        if field in self.doc_included_field_lst:
            # self.projection |=  {field: 1} # Merge the projection dictionary with the field
            self.filter[field] = value

        elif field in self.doc_excluded_field_lst:
            # Fields excluded from the document and 'update_log' dictionary
            sample = Sample().get_by_field(field, [value])

            if sample is None or len(sample) == 0:
                return []

            copo_id = sample[0]['_id']
            self.filter['copo_id'] = copo_id
        else:
            # Fields in the 'update_log' dictionary
            self.filter['update_log'] = {'$elemMatch': {field: value}}

        audits = cursor_to_list(
            self.get_collection_handle().find(self.filter, self.projection)
        )

        if not audits:
            return out

        merged_df, audit_addtl_info = self.get_merged_audit_and_sample_info(audits)

        # Iterate over each row in the dataframe that has existing samples
        # and merge the 'update_log' with 'audit_addtl_info'
        out = []
        for _, row in merged_df.iterrows():
            sample_type = row.get('sample_type_audit', '')

            # Fetch the corresponding audit_addtl_info for the row's copo_id
            copo_id = str(row.get('copo_id_audit', ''))
            audit_info = audit_addtl_info.get(copo_id, {})

            # Merge each log entry in the 'update_log_sample' with the corresponding 'audit_info'
            update_log = []
            logs = row.get('update_log') or []
            for x in logs:
                x |= audit_info

                if (
                    field not in self.doc_included_field_lst
                    and field not in self.doc_excluded_field_lst
                ):
                    if x[field] == value:
                        update_log.append(x)
                else:
                    update_log.append(x)

            if update_log:
                out.append({'sample_type': sample_type, 'update_log': update_log})
        return out

    def get_sample_update_audits_by_update_type(self, sample_type_list, update_type):
        out = []

        self.filter['update_log'] = {'$elemMatch': {'update_type': update_type}}

        if sample_type_list:
            self.filter['sample_type'] = {'$in': sample_type_list}

        audits = cursor_to_list(
            self.get_collection_handle().find(self.filter, self.projection)
        )

        if not audits:
            return out

        merged_df, audit_addtl_info = self.get_merged_audit_and_sample_info(audits)

        # Iterate over each row in the dataframe that has existing samples
        # and merge the 'update_log' with 'audit_addtl_info'
        out = []
        for _, row in merged_df.iterrows():
            logs = row.get('update_log') or []
            sample_type = row.get('sample_type_audit', '')

            # Fetch the corresponding audit_addtl_info for the row's copo_id
            copo_id = str(row.get('copo_id_audit', ''))
            audit_info = audit_addtl_info.get(copo_id, {})

            update_log = [
                log | audit_info
                for log in logs
                if log.get('update_type', '') == update_type
            ]

            # If merged data exists, append to the output list
            if update_log:
                out.append({'sample_type': sample_type, 'update_log': update_log})
        return out

    def get_sample_update_audits_by_date(self, d_from, d_to):
        out = []

        self.filter['sample_type'] = {'$in': helpers.get_tol_profile_types()}
        self.filter['update_log'] = {
            '$elemMatch': {'time_updated': {'$gte': d_from, '$lt': d_to}}
        }

        audits = cursor_to_list(
            self.get_collection_handle()
            .find(self.filter, self.projection)
            .sort([['update_log.time_updated', -1]])
        )

        if not audits:
            return out

        merged_df, audit_addtl_info = self.get_merged_audit_and_sample_info(audits)

        # Iterate over each row in the dataframe that has existing samples
        # and merge the 'update_log' with 'audit_addtl_info'
        out = []
        for _, row in merged_df.iterrows():
            logs = row.get('update_log') or []
            sample_type = row.get('sample_type_audit', '')

            # Fetch the corresponding audit_addtl_info for the row's copo_id
            copo_id = str(row.get('copo_id_audit', ''))
            audit_info = audit_addtl_info.get(copo_id, {})

            # Merge each log entry in the 'update_log_sample' with the corresponding 'audit_info'
            update_log = [log | audit_info for log in logs]

            if update_log:
                out.append({'sample_type': sample_type, 'update_log': update_log})
        return out


class TestObjectType(DAComponent):
    def __init__(self, profile_id=None):
        super(TestObjectType, self).__init__(profile_id=profile_id, component="test")


class Publication(DAComponent):
    def __init__(self, profile_id=None, subcomponent=None):
        super(Publication, self).__init__(
            profile_id, "publication", subcomponent=subcomponent
        )


class Annotation(DAComponent):
    def __init__(self, profile_id=None, subcomponent=None):
        super(Annotation, self).__init__(
            profile_id, "annotation", subcomponent=subcomponent
        )


class Person(DAComponent):
    def __init__(self, profile_id=None, subcomponent=None):
        super(Person, self).__init__(profile_id, "person", subcomponent=subcomponent)

    def create_sra_person(self):
        """
        creates an (SRA) person record and attach to profile
        Returns:
        """

        people = self.get_all_records()
        sra_roles = list()
        for record in people:
            for role in record.get("roles", list()):
                sra_roles.append(role.get("annotationValue", str()))

        # has sra roles?
        has_sra_roles = all(
            x in sra_roles for x in ['SRA Inform On Status', 'SRA Inform On Error']
        )

        if not has_sra_roles:
            try:
                user = helpers.get_current_user()

                auto_fields = {
                    'copo.person.roles.annotationValue': 'SRA Inform On Status',
                    'copo.person.lastName': user.last_name,
                    'copo.person.firstName': user.first_name,
                    'copo.person.roles.annotationValue___0___1': 'SRA Inform On Error',
                    'copo.person.email': user.email,
                }
            except Exception as e:
                logger.exception(e)
                pass
            else:
                kwargs = dict()
                self.save_record(auto_fields, **kwargs)
        return


class Stats(DAComponent):
    def __init__(self, profile=None, subcomponent=None):
        super(Stats, self).__init__(profile, "stats", subcomponent=subcomponent)

    def update_stats(self):
        datafiles = DataFile().get_collection_handle().count_documents({})
        profiles = handle_dict["profile"].count_documents({})
        samples = handle_dict["sample"].count_documents({})
        users = users = len(User.objects.all())
        out = {
            "datafiles": datafiles,
            "profiles": profiles,
            "samples": samples,
            "users": users,
            "date": str(date.today()),
        }
        self.get_collection_handle().insert_one(out)


class Description(DAComponent):
    def __init__(self, profile_id=None, subcomponent=None):
        super(Description, self).__init__(
            profile_id, "description", subcomponent=subcomponent
        )
        self.DescriptionCollection = self.get_collection_handle()

    def GET(self, id):
        doc = self.DescriptionCollection.find_one({"_id": ObjectId(id)})
        if not doc:
            pass
        return doc

    def get_all_records_columns(
        self, sort_by='_id', sort_direction=-1, projection=dict(), filter_by=dict()
    ):
        return cursor_to_list(
            self.DescriptionCollection.find(filter_by, projection).sort(
                [[sort_by, sort_direction]]
            )
        )


class EnaFileTransfer(DAComponent):
    def __init__(self, profile_id=None, subcomponent=None):
        super(EnaFileTransfer, self).__init__(
            profile_id, "enaFileTransfer", subcomponent=subcomponent
        )
        self.profile_id = profile_id
        # self.component = str()

    def get_pending_transfers(self):
        result_list = []
        result = self.get_collection_handle().find(
            {"transfer_status": {"$nin": [2, 5]}, "status": "pending"}
        )

        result_list = list(result)

        # at most download / upload 2 files at the same time and
        # select 1 download or 1 upload for every run, trying to slow down the process
        is_found = False
        transfer_status = choice([2, 5])
        i = 0
        while not is_found and i < 2:
            i += 1
            transfer_status = 2 if transfer_status == 5 else 5
            count = self.get_collection_handle().count_documents(
                {"transfer_status": transfer_status, "status": "processing"}
            )
            if count <= 1:
                result = (
                    self.get_collection_handle()
                    .find({"transfer_status": transfer_status, "status": "pending"})
                    .limit(1)
                )
                records = list(result)
                if records:
                    result_list.extend(records)
                    is_found = True

        return result_list

    def get_processing_transfers(self):
        return self.get_collection_handle().find(
            {"transfer_status": {"$gt": 0}, "status": "processing"}
        )

    def claim_pending_transfer(self, tx_id):
        """Atomically claim a single transfer record by flipping it from
        'pending' to 'processing'. The status condition is part of the same
        update, so only one concurrent caller can win the claim; others get
        None back and should skip the record.

        This replaces the old read-then-set_processing pattern, which had a
        race under gevent concurrency: the beat task fires every 10s while a
        transfer is still running, and the mongo read in get_pending_transfers
        is a gevent yield point, so two greenlets could read the same record as
        'pending' before either marked it 'processing' and both upload it.
        """
        return self.get_collection_handle().find_one_and_update(
            {"_id": ObjectId(tx_id), "status": "pending"},
            {"$set": {"status": "processing", "last_checked": helpers.get_datetime()}},
            return_document=pymongo.ReturnDocument.AFTER,
        )

    def set_pending(self, tx_id):
        self.get_collection_handle().update_one(
            {"_id": ObjectId(tx_id)},
            {"$set": {"status": "pending", "last_checked": helpers.get_datetime()}},
        )

    def set_complete(self, tx_id):
        self.get_collection_handle().update_one(
            {"_id": ObjectId(tx_id)},
            {"$set": {"status": "complete", "last_checked": helpers.get_datetime()}},
        )

    def get_transfer_status_by_local_path(self, profile_id, local_paths):
        # return self.get_collection_handle().find({"profile_id"})
        result = self.get_collection_handle().find(
            {"local_path": {"$in": local_paths}, "profile_id": profile_id},
            {"transfer_status": 1, "local_path": 1, "status": 1, "is_archived": 1},
        )
        result_map = {x["local_path"]: x for x in list(result)}
        return result_map

    def get_transfer_status_by_ecs_path(self, ecs_locations):
        result = self.get_collection_handle().find(
            {"ecs_location": {"$in": ecs_locations}},
            {"ecs_location": 1, "status": 1, "is_archived": 1},
        )
        result_map = {x["ecs_location"]: x for x in list(result)}
        return result_map

    def complete_remote_transfer_status_by_ecs_path(self, ecs_locations):
        self.get_collection_handle().update_many(
            {"ecs_location": {"$in": ecs_locations}, "status": "complete"},
            {"$set": {"status": "ena_complete"}},
        )


class APIValidationReport(DAComponent):
    def __init__(self, profile_id=None, subcomponent=None):
        super(APIValidationReport, self).__init__(
            profile_id, "apiValidationReport", subcomponent=subcomponent
        )

    def set_complete(self, report_id):
        self.get_collection_handle().update_one(
            {"_id": ObjectId(report_id)}, {"$set": {"status": "complete"}}
        )

    def set_running(self, report_id):
        self.get_collection_handle().update_one(
            {"_id": ObjectId(report_id)}, {"$set": {"status": "running"}}
        )

    def set_failed(self, report_id, msg):
        # make tuple list of text replacements for html elements
        replacements = list()
        replacements.append(("<h4>", "\r"))
        replacements.append(("</h4>", ""))
        replacements.append(("<ol>", ""))
        replacements.append(("</ol>", ""))
        replacements.append(("<li>", "\r"))
        replacements.append(("</li>", ""))
        replacements.append(("<strong>", ""))
        replacements.append(("</strong>", ""))
        for el in replacements:
            msg = msg.replace(el[0], el[1])
        self.get_collection_handle().update_one(
            {"_id": ObjectId(report_id)}, {"$set": {"status": "failed", "content": msg}}
        )


class CopoGroup(DAComponent):
    def __init__(self):
        super(CopoGroup, self).__init__(None, "group", subcomponent=None)
        self.Group = self.get_collection_handle()

    def get_by_owner(self, owner_id):
        doc = self.Group.find({'owner_id': owner_id})
        if not doc:
            return list()
        return doc

    def get_group_names(self, owner_id=None, with_id=False):
        if not owner_id:
            owner_id = helpers.get_user_id()

        projection = {'_id': 1, 'name': 1} if with_id else {'_id': 0, 'name': 1}

        doc = list(self.Group.find({'owner_id': owner_id}, projection))
        if not doc:
            return list()
        return doc

    def create_shared_group(self, name, description, owner_id=None):
        group_names = self.get_group_names()
        group_fields = helpers.json_to_pytype(DB_TEMPLATES['COPO_GROUP'])

        if not owner_id:
            owner_id = helpers.get_user_id()

        if any(x['name'] == name for x in group_names):
            return False  # Group name already exists
        else:
            group_fields['owner_id'] = owner_id
            group_fields['name'] = name
            group_fields['description'] = description
            group_fields['date_created'] = helpers.get_datetime().strftime(
                "%d-%m-%Y %H:%M:%S"
            )
            # Get inserted document ID
            return self.Group.insert_one(group_fields).inserted_id

    def edit_group(self, group_id, name, description):
        update_info = {}
        group_names = self.get_group_names(with_id=True)

        update_info['name'] = name
        update_info['description'] = description
        update_info['date_modified'] = helpers.get_datetime().strftime(
            "%d-%m-%Y %H:%M:%S"
        )

        if any(str(x['_id']) == group_id and x['name'] != name for x in group_names):
            # If edited group name is not equal to the existing group name
            # but the group ID is the matchES the current group ID, update the document
            self.Group.find_one_and_update(
                {"_id": ObjectId(group_id)}, {"$set": update_info}
            )
            return True
        elif any(str(x['_id']) != group_id and x['name'] == name for x in group_names):
            # If edited group name is equal to an existing group name
            # and the group ID does not match the current group ID, return an error
            return False  # Group name already exists
        else:
            # Update document
            self.Group.find_one_and_update(
                {"_id": ObjectId(group_id)}, {"$set": update_info}
            )
            return True

    def delete_group(self, group_id):
        result = self.Group.delete_one({'_id': ObjectId(group_id)})
        return result.deleted_count > 0

    def view_shared_group(self, group_id):
        group = cursor_to_list(self.Group.find({"_id": ObjectId(group_id)}))

        if group:
            return group[0]
        else:
            return False

    def get_shared_users_info_by_owner_and_profile_id(self, owner_id, profile_id):
        # Get user name and email address of the shared users of a profile
        # NB: 'member_ids' is a list of dictionaries containing user IDs
        member_ids = cursor_to_list(
            self.Group.find(
                {'owner_id': owner_id, 'shared_profile_ids': {'$in': [profile_id]}},
                {'_id': 0, 'member_ids': 1},
            )
        )
        shared_users_info = list()

        if not member_ids:
            return list()

        for u in member_ids:
            user_ids = u.get('member_ids', list())
            for id in user_ids:
                shared_user = User.objects.get(pk=id)
                x = {
                    'email': shared_user.email,
                    'name': f"{shared_user.first_name} {shared_user.last_name}",
                }
                shared_users_info.append(x)
        return shared_users_info

    def get_member_ids_of_profile(self, profile_id):
        # IDs of the users that a profile is shared with
        groups = self.Group.find(
            {'shared_profile_ids': ObjectId(profile_id)}, {'member_ids': 1}
        )
        return [user_id for group in groups for user_id in group.get('member_ids', [])]

    def add_profile(self, group_id, profile_id):
        return self.Group.update_one(
            {'_id': ObjectId(group_id)},
            {'$push': {'shared_profile_ids': ObjectId(profile_id)}},
        )

    def remove_profile(self, group_id, profile_id):
        return self.Group.update_one(
            {'_id': ObjectId(group_id)},
            {'$pull': {'shared_profile_ids': ObjectId(profile_id)}},
        )

    def get_profiles_for_group_info(self, group_id):
        from .profile_da import Profile

        # If current logged in  user is in the 'data_manager' group i.e.
        # if current user is a member of the  COPO development team, return all profiles
        # If not, return only the profiles for the current logged in user
        member_groups = helpers.get_group_membership_as_string()
        profiles = (
            Profile().get_profiles(filter='all_profiles')
            if 'data_managers' in member_groups
            else Profile().get_for_user(helpers.get_user_id())
        )
        p_list = cursor_to_list(profiles)

        # Sort list of profiles by 'title' key
        p_list = sorted(p_list, key=lambda x: x['title'])

        group = CopoGroup().get_record(group_id)

        if p_list and group:
            for p in p_list:
                if p['_id'] in group['shared_profile_ids']:
                    p['selected'] = True
                else:
                    p['selected'] = False
        return p_list

    def get_users_for_group_info(self, group_id):
        group = CopoGroup().get_record(group_id)
        user_list = list()

        if group:
            member_ids = group['member_ids']

            for u in member_ids:
                usr = User.objects.get(pk=u)
                x = {
                    'id': usr.id,
                    'first_name': usr.first_name,
                    'last_name': usr.last_name,
                    'email': usr.email,
                    'username': usr.username,
                }
                user_list.append(x)
        return user_list

    def add_user_to_group(self, group_id, user_id):
        return self.Group.update_one(
            {'_id': ObjectId(group_id)}, {'$addToSet': {'member_ids': user_id}}
        )

    def remove_user_from_group(self, group_id, user_id):
        return self.Group.update_one(
            {'_id': ObjectId(group_id)}, {'$pull': {'member_ids': user_id}}
        )

    def get_group_by_profile(self, profile_id):
        groups = self.Group.find({"shared_profile_ids": ObjectId(profile_id)})
        return cursor_to_list(groups)

    def create_group_for_profile(self, profile_id, group_name, owner_id):
        group_fields = helpers.json_to_pytype(DB_TEMPLATES['COPO_GROUP'])
        group_fields['owner_id'] = owner_id
        group_fields['name'] = group_name
        group_fields['description'] = 'Auto-generated group for profile sharing'
        group_fields['date_created'] = helpers.get_datetime().strftime(
            "%d-%m-%Y %H:%M:%S"
        )
        group_fields['shared_profile_ids'] = [ObjectId(profile_id)]
        # Get inserted document ID
        return self.Group.insert_one(group_fields).inserted_id

    def add_users_to_group(self, group_id, user_ids):
        return self.Group.update_one(
            {'_id': ObjectId(group_id)},
            {'$addToSet': {'member_ids': {"$each": user_ids}}},
        )

    def remove_users_from_group(self, group_id, user_ids):
        return self.Group.update_one(
            {'_id': ObjectId(group_id)}, {'$pull': {'member_ids': {"$in": user_ids}}}
        )


class DataFile(DAComponent):
    def __init__(self, profile_id=None, subcomponent=None):
        super(DataFile, self).__init__(
            profile_id=profile_id, component="datafile", subcomponent=subcomponent
        )

    def get_image_file_names_by_specimen_id(self, specimen_ids):
        from .sample_da import Sample

        # Get sample by SPECIMEN_ID
        samples = Sample().get_by_field('SPECIMEN_ID', specimen_ids)
        sample_type = samples[0].get('sample_type', '') if samples else ''
        sample_type = "DToL" if sample_type in ["asg", "dtol"] else sample_type.upper()

        # Specimen is also known as the  source
        specimen = (
            samples[0].get(
                'sampleDerivedFrom',
                samples[0].get('sampleSameAs', samples[0].get('sampleSymbiontOf', '')),
            )
            if samples
            else ''
        )

        # Match the SPECIMEN_ID to the beginning of the image file name using regex
        specimen_ids_regex = [regex.Regex(f'^{x}') for x in specimen_ids]
        projection = {'_id': 0, 'file_location': 1}

        filter = dict()
        filter['name'] = {'$in': specimen_ids_regex}
        filter['bucket_name'] = {'$exists': False}
        filter['ecs_location'] = {'$exists': False}
        filter['file_location'] = {'$exists': True, '$ne': ''}

        cursor = self.get_collection_handle().find(filter, projection)

        results = list(cursor)

        # Get values from the list of dictionaries
        image_filenames = [
            x for element in results for x in element.values() if results
        ]

        # Check if the filename path exists in the database
        # If it does not, retrieve the image file path from BioImage Archive (BIA).
        # NB: Accepted sample records that have images would have their images uploaded to BIA
        bia_image_file_prefix = f'{settings.BIA_IMAGE_URL_PREFIX}{sample_type}/'
        if image_filenames and specimen:
            for x in image_filenames:
                filename = os.path.basename(x)
                # Check if image has been uploaded to BIA
                logger.log(f'Checking for BIA image URL for: {filename}')

                bia_image_url = helpers.check_and_save_bia_image_url(
                    f'{bia_image_file_prefix}{filename}'
                )
                if bia_image_url and not os.path.exists(x) and bia_image_url != x:
                    logger.log('BIA image URL found...updating image URL')

                    image_filenames[image_filenames.index(x)] = bia_image_url
                    _, _, file_suffix = filename.rpartition('_')

                    filter['name'] = (
                        f'{specimen_ids[image_filenames.index(x)]}-{file_suffix}'
                    )
                    self.get_collection_handle().update_one(
                        filter,
                        {'$set': {'file_location': bia_image_url}},
                    )
                else:
                    # Image does not exist in BIA so the local image path will be used
                    local_image_file_path = x.replace('/archive/', '/')
                    image_filenames[image_filenames.index(x)] = local_image_file_path

                    if not os.path.exists(local_image_file_path):
                        logger.error(
                            f'Image file path does not exist: {local_image_file_path}'
                        )

        # Return a list of image file paths ensuring that each begins with one '/'.
        image_filenames = [
            f'/{x}' if 'media' in x and not x.startswith(('/', 'http')) else x
            for x in image_filenames
        ]
        return image_filenames

    def insert_sample_ids(self, file_name, sample_ids):
        self.get_collection_handle().update_one(
            {"name": file_name},
            {
                "$push": {
                    "description.attributes.attach_samples.study_samples": {
                        "$each": sample_ids
                    }
                }
            },
        )

    def update_bioimage_name(self, file_name, bioimage_name, bioimage_path):
        self.get_collection_handle().update_one(
            {"name": file_name},
            {"$set": {"bioimage_name": bioimage_name, "file_location": bioimage_path}},
        )

    def get_records_by_field(self, field, value):
        sub = self.get_collection_handle().find({field: value})
        return cursor_to_list(sub)

    def get_records_by_fields(self, fields):
        sub = self.get_collection_handle().find(fields)
        return cursor_to_list(sub)

    def get_datafile_names_by_name_regx(self, names):
        regex_names = [re.compile(f"^{name}") for name in names]
        sub = self.get_collection_handle().find(
            {
                "name": {"$in": regex_names},
                "bioimage_name": {"$ne": ""},
                "deleted": helpers.get_not_deleted_flag(),
            },
            {"name": 1, "_id": 0},
        )
        datafiles = cursor_to_list(sub)
        result = [i["name"] for i in datafiles if i['name']]
        return set(result)

    def update_file_hash(self, file_oid, file_hash):
        self.get_collection_handle().update_one(
            {"_id": file_oid}, {"$set": {"file_hash": file_hash}}
        )


class DataFileChecksum(DAComponent):
    '''
    The MD5 file checksum of bytes that are stored in S3 are keyed by a
    bucket_name, file_name and etag. The `etag` identifies a datafile upload so,
    re-uploading a data file invalidates the previously stored MD5 checksum.

    `bucket_name` and `file_name` are the S3 bucket and key. They are named
    the same as in the DataFileCollection.

    Unlike `file_hash`, which holds the data file checksum that a user
    provides in a manifest, the `etag` is what was actually computed
    from the object itself.

    Status: 'pending' (hash was requested), 'done' or 'failed'.

    Each record also holds the `profile_id` that the data file belongs to.
    S3 buckets are named after the profile so, the profile ID is the bucket name.
    '''

    # A pending file hash older than 24 hours is assumed as lost
    # (e.g. this can happen after a worker restart)
    STALE_PENDING_HOURS = 24

    def __init__(self, profile_id=None, subcomponent=None):
        super(DataFileChecksum, self).__init__(
            profile_id=profile_id,
            component='datafileChecksum',
            subcomponent=subcomponent,
        )

    def get_md5_map(self, bucket_name, etags):
        # return {file_name: md5} for files whose current etag has a computed md5
        if not etags:
            return dict()
        docs = self.get_collection_handle().find(
            {
                'bucket_name': bucket_name,
                'file_name': {'$in': list(etags.keys())},
                'status': 'done',
            },
            {'file_name': 1, 'etag': 1, 'md5': 1},
        )
        return {
            doc['file_name']: doc['md5']
            for doc in docs
            if etags.get(doc['file_name']) == doc['etag']
        }

    def claim(self, bucket_name, file_name, etag):
        '''
        Mark the object as pending so that only one hash task will run for it.
        Return `True` if the hash task should be started i.e. the object
        has never been hashed since a previous attempt failed or became stale.
        '''
        now = helpers.get_datetime()
        result = self.get_collection_handle().update_one(
            {'bucket_name': bucket_name, 'file_name': file_name, 'etag': etag},
            {
                '$setOnInsert': {
                    'profile_id': bucket_name,
                    'status': 'pending',
                    'date_modified': now,
                }
            },
            upsert=True,
        )
        if result.upserted_id:
            return True
        stale = now - timedelta(hours=self.STALE_PENDING_HOURS)
        result = self.get_collection_handle().update_one(
            {
                'bucket_name': bucket_name,
                'file_name': file_name,
                'etag': etag,
                '$or': [
                    {'status': 'failed'},
                    {'status': 'pending', 'date_modified': {'$lt': stale}},
                ],
            },
            {'$set': {'status': 'pending', 'date_modified': now}},
        )
        return result.modified_count > 0

    def set_md5(self, bucket_name, file_name, etag, md5):
        self.get_collection_handle().update_one(
            {'bucket_name': bucket_name, 'file_name': file_name, 'etag': etag},
            {
                '$set': {
                    'profile_id': bucket_name,
                    'md5': md5,
                    'status': 'done',
                    'date_modified': helpers.get_datetime(),
                }
            },
            upsert=True,
        )
        # Drop hashes of earlier data file uploads that have the same file name
        self.get_collection_handle().delete_many(
            {'bucket_name': bucket_name, 'file_name': file_name, 'etag': {'$ne': etag}}
        )

    def set_failed(self, bucket_name, file_name, etag):
        self.get_collection_handle().update_one(
            {'bucket_name': bucket_name, 'file_name': file_name, 'etag': etag},
            {'$set': {'status': 'failed', 'date_modified': helpers.get_datetime()}},
        )

    def remove(self, bucket_name, file_names, etag=None):
        query = {'bucket_name': bucket_name, 'file_name': {'$in': list(file_names)}}
        if etag:
            query['etag'] = etag
        self.get_collection_handle().delete_many(query)


class EnaChecklist(DAComponent):
    def __init__(self, profile_id=None, subcomponent=None):
        super(EnaChecklist, self).__init__(
            profile_id=profile_id, component="enaChecklist", subcomponent=subcomponent
        )

    def get_checklist(
        self, checklist_id, with_read=True, for_dtol=False, with_sample=True
    ):
        checklists = self.execute_query({"primary_id": checklist_id})
        if checklists:
            checklist = checklists[0]
            if checklist_id != 'read' and with_read:
                checklists = self.execute_query({"primary_id": "read"})
                if checklists:
                    read_checklist = checklists[0]
                    fields = read_checklist.get("fields", {})
                    fields.update(checklist["fields"])
                    checklist["fields"] = fields

            df = pd.DataFrame.from_dict(checklist["fields"], orient='index')

            if "read_field" in df.columns:
                df["read_field"] = df["read_field"].astype(object).fillna(False)

            if for_dtol:
                df["for_dtol"] = (
                    df["for_dtol"].astype(object).fillna(True)
                    if "for_dtol" in df.columns
                    else True
                )
                df = df.loc[df["for_dtol"] == True]
            else:
                df["for_dtol"] = (
                    df["for_dtol"].astype(object).fillna(False)
                    if "for_dtol" in df.columns
                    else False
                )
                df = df.loc[df["for_dtol"] == False]

            if with_sample and with_read:
                df = df.loc[
                    (df["shown_when_no_sample"] == False)
                    | (df["shown_when_no_sample"].isnull())
                ]
            # df.set_index("name", drop=False, inplace=True)
            df = df.astype(object).fillna("")
            checklist["fields"] = df.to_dict('index')
            return checklist

    def get_barcoding_checklists_no_fields(self):
        return self.get_all_records_columns(
            filter_by={"primary_id": {"$in": settings.BARCODING_CHECKLIST}},
            projection={"primary_id": 1, "name": 1, "description": 1},
        )

    # obsolete
    def get_sample_checklists_no_fields(self):
        # Get all sample checklists with 'ERC' or 'read' as the checklist
        # ID prefix except the default sample checklist (ERC000011)
        return self.get_all_records_columns(
            filter_by={"primary_id": {"$regex": "^(ERC|read)", "$nin": ["ERC000011"]}},
            projection={"primary_id": 1, "name": 1, "description": 1},
        )

    def get_read_checklist_no_fields(self):
        return self.get_all_records_columns(
            filter_by={"primary_id": {"$regex": "^(read)"}},
            projection={"primary_id": 1, "name": 1, "description": 1},
        )

    def get_general_sample_checklists_no_fields(self):
        # Get all general sample checklists with 'ERC' or 'COPO' as the checklist
        # ID prefix except the default sample checklist (ERC000011)
        return self.get_all_records_columns(
            filter_by={"primary_id": {"$regex": "^(ERC|COPO)", "$nin": ["ERC000011"]}},
            projection={"primary_id": 1, "name": 1, "description": 1},
        )


class EnaReadPlatformCollection(DAComponent):
    def __init__(self, profile_id=None, subcomponent=None):
        super(EnaReadPlatformCollection, self).__init__(
            profile_id=profile_id,
            component='ena_read_platform',
            subcomponent=subcomponent,
        )

    def get_platforms(self):
        return cursor_to_list(
            self.get_collection_handle().find(
                {}, {'_id': 0, 'platform': 1, 'instruments': 1}
            )
        )

    def get_sequencing_instrument_dropdown(self):
        platforms = self.get_platforms()
        dropdown = []

        for x in platforms:
            platform = x['platform']

            for instrument in x.get('instruments', []):
                dropdown.append(
                    {'value': instrument, 'label': instrument, 'platform': platform}
                )
        return dropdown
