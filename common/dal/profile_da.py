import re

import pymongo
from bson.errors import InvalidId
from bson.objectid import ObjectId
from django.contrib.auth.models import User
from django.core.exceptions import ObjectDoesNotExist

import common.schemas.utils.data_utils as d_utils
from common.dal.mongo_util import cursor_to_list, cursor_to_list_str
from common.lookup.lookup import (
    PROFILE_DESCRIPTION_MIN_LENGTH,
    PROFILE_TITLE_MIN_LENGTH,
)
from common.utils import helpers
from common.utils.helpers import get_class
from common.utils.logger import Logger
from src.apps.copo_core.models import ProfileType

from .collections import handle_dict
from .copo_base_da import DAComponent

logger = Logger()

# These are MongoDB database collections whose records
# for a profile do not prevent it from being deleted
COLLECTIONS_NOT_BLOCKING_PROFILE_DELETION = {
    'apiValidationReport',
    'audit',
    'enaChecklist',
    'ena_read_platform',
    'person',
    'profile',
    'repository',
    'schemas',
    'stats',
    'submissionQueue',
    'validationQueue',
}


class ProfileInfo:
    def __init__(self, profile_id=None):
        self.profile_id = profile_id

    def get_counts(self):
        status = dict()
        """
        Method to return current numbers of Publication, Person, Data,
        Sample, Accessions and Submission objects in the given profile
        :return: Dictionary containing the data
        """
        """
        num_dict = dict(num_pub="publication",
                        num_person="person",
                        num_data="datafile",
                        num_sample="sample",
                        num_accessions="accessions",
                        num_submission="submission",
                        num_annotation="annotation",
                        num_temp="metadata_template",
                        num_seqannotation="seqannotation",
                        num_assembly="assembly",
                        num_read="sample"
                        )


        profile_type = Profile().get_type(self.profile_id)
        for k, v in num_dict.items():

            if v in handle_dict:
                if v == "accessions":
                    if "Stand-alone" in profile_type:
                        # Stand-alone projects
                        status[k] = handle_dict["submission"].count_documents({"$and": [
                            {"profile_id": self.profile_id, "repository": "ena",
                             "accessions": {"$exists": True, "$ne": {}}}]})

                    if any(x.upper() in profile_type for x in helpers.get_tol_profile_types(is_uppercase=True)):
                        # Other projects
                        status[k] = handle_dict.get(v).count_documents({"$and": [
                            {'profile_id': self.profile_id, "biosampleAccession": {"$exists": True, "$ne": ""}}]})
                else:
                    status[k] = handle_dict.get(v).count_documents(
                        {'profile_id': self.profile_id})
        """
        return status

    def source_count(self):
        return handle_dict["source"].count_documents(
            {'profile_id': self.profile_id, 'deleted': helpers.get_not_deleted_flag()}
        )


class Profile(DAComponent):
    def __init__(self, profile_id=None, subcomponent=None):
        super(Profile, self).__init__(None, "profile", subcomponent=subcomponent)

    def get_num(self):
        return self.get_collection_handle().count_documents({})

    def get_all_profiles(self, user=None, id_only=False):
        mine = list(self.get_for_user(user, id_only))
        shared = list(self.get_shared_for_user(user, id_only))
        return shared + mine

    def get_type(self, profile_id):
        p = self.get_collection_handle().find_one({"_id": ObjectId(profile_id)})

        if p:
            return p.get("type", "").upper()
        else:
            return False

    def get_associated_type(self, profile_id):
        p = self.get_collection_handle().find_one({"_id": ObjectId(profile_id)})

        associated_type = []

        if p:
            associated_type = p.get("associated_type", [])

        return associated_type

    def get_for_user(self, user=None, id_only=False):
        if not user:
            user = helpers.get_current_user().id

        if id_only:
            docs = self.get_collection_handle().find(
                {"user_id": user, "deleted": helpers.get_not_deleted_flag()}, {"_id": 1}
            )
        else:
            docs = (
                self.get_collection_handle()
                .find({"user_id": user, "deleted": helpers.get_not_deleted_flag()})
                .sort('date_modified', pymongo.DESCENDING)
            )

        if docs:
            return docs
        else:
            return None

    def get_shared_for_user(self, user=None, id_only=False):
        # get profiles shared with user
        if not user:
            user = helpers.get_current_user().id
        groups = handle_dict["group"].find({'member_ids': str(user)})

        p_list = list()
        for g in groups:
            gp = dict(g)
            p_list.extend(gp['shared_profile_ids'])

        # remove duplicates
        # p_list = list(set(p_list))

        if id_only:
            docs = self.get_collection_handle().find(
                {"_id": {"$in": p_list}, "deleted": helpers.get_not_deleted_flag()},
                {"_id": 1, "type": 1},
            )
        else:
            docs = (
                self.get_collection_handle()
                .find(
                    {"_id": {"$in": p_list}, "deleted": helpers.get_not_deleted_flag()}
                )
                .sort("date_modified", pymongo.DESCENDING)
            )

        out = list(docs)
        for d in out:
            d['shared'] = True

        return out

    def save_record(self, auto_fields=dict(), **kwargs):
        from .copo_da import Person
        from .sample_da import Sample

        new_record = False
        profile_type = auto_fields.get("copo.profile.type", "")

        rec = {"status": "success", "message": ""}

        if not kwargs.get("target_id", str()):
            new_record = True
            for k, v in dict(
                copo_id=helpers.get_copo_id(), user_id=helpers.get_user_id()
            ).items():
                auto_fields[self.get_qualified_field(k)] = v

        type = auto_fields.get("copo.profile.type", "")
        profile_type_def = ProfileType.objects.filter(type=type).first()

        if profile_type_def:
            pre_action = profile_type_def.pre_save_action
            if pre_action:
                index = pre_action.rfind(".")
                provider = pre_action[0:index]
                method = pre_action[index + 1 :]
                result = getattr(get_class(provider), method)(auto_fields, **kwargs)
                if result:
                    rec["status"] = result.get("status", "success")
                    rec["message"] = result.get("message", "")

        if rec["status"] == "success":
            # Retain previous profile record so that a post-save action can restore it
            # if the save has to be undone
            previous_record = (
                None if new_record else self.get_record(kwargs.get("target_id"))
            )
            schema = self.get_component_schema(profile_type=type)
            rec = super(Profile, self).save_record(auto_fields, schema=schema, **kwargs)

            if profile_type_def:
                post_action = profile_type_def.post_save_action
                if post_action:
                    index = post_action.rfind(".")
                    provider = post_action[0:index]
                    method = post_action[index + 1 :]
                    result = getattr(get_class(provider), method)(
                        rec, new_record=new_record, previous_record=previous_record
                    )
                    if result:
                        rec["status"] = result.get("status", "success")
                        rec["message"] = result.get("message", "")

                # Trigger after save actions, unless the `post-save` action
                # undid the save (e.g. when an EDP profile whose Sapio project sync failed)
                if new_record and rec.get("status") != "error":
                    Person(profile_id=str(rec["_id"])).create_sra_person()
        return rec

    def add_dataverse_details(self, profile_id, dataverse):
        handle_dict['profile'].update_one(
            {'_id': ObjectId(profile_id)}, {'$set': {'dataverse': dataverse}}
        )

    def check_for_dataverse_details(self, profile_id):
        p = self.get_record(profile_id)
        if 'dataverse' in p:
            return p['dataverse']

    def add_dataverse_dataset_details(self, profile_id, dataset):
        handle_dict['profile'].update_one(
            {'_id': profile_id}, {'$push': {'dataverse.datasets': dataset}}
        )
        return [dataset]

    def check_for_dataset_details(self, profile_id):
        p = self.get_record(profile_id)
        if 'dataverse' in p:
            if 'datasets' in p['dataverse']:
                return p['dataverse']['datasets']

    def get_profiles(
        self,
        filter="all_profiles",
        group_filter=None,
        search_filter=None,
        sort_by="date_created",
        dir=-1,
    ):
        from .sample_da import Sample

        profile_condition = {}

        # If a search filter is provided, apply the text search
        if search_filter:
            profile_ids_from_sample = (
                Sample()
                .get_collection_handle()
                .distinct("profile_id", {"$text": {"$search": search_filter}})
            )
            profile_oids_from_sample = [ObjectId(id) for id in profile_ids_from_sample]
            profile_condition = {
                "$or": [
                    {"_id": {"$in": profile_oids_from_sample}},
                    {"title": {"$regex": search_filter, "$options": "i"}},
                ]
            }

        # Add group filter condition if provided
        if group_filter:
            profile_condition["type"] = group_filter

        # Filter by associated profiles if needed
        if filter == "my_profiles":
            associated_profile_types = helpers.get_users_associated_profile_checkers()
            profile_condition["associated_type"] = {
                "$in": [str(x.name) for x in associated_profile_types]
            }

        # Query the Profiles collection
        p = (
            self.get_collection_handle()
            .find(profile_condition)
            .sort(sort_by, pymongo.DESCENDING if dir == -1 else pymongo.ASCENDING)
        )
        return cursor_to_list(p)

    def get_profile_records(self, data, currentUser=True):
        # from common.schemas.utils import data_utils
        p = None
        owner_id = helpers.get_user_id()

        if type(data) == str:
            if currentUser:
                p = (
                    self.get_collection_handle()
                    .find(
                        {"user_id": owner_id, "type": {"$regex": data, "$options": "i"}}
                    )
                    .sort("date_created", pymongo.DESCENDING)
                )
            else:

                p = (
                    self.get_collection_handle()
                    .find({"type": {"$regex": data, "$options": "i"}})
                    .sort("date_created", pymongo.DESCENDING)
                )
        return cursor_to_list(p)

    def get_profiles_based_on_sample_data(self, projects, manifest_ids):
        profile_ids = handle_dict["sample"].get_profile_id_by_project_and_manifest_id(
            projects, manifest_ids
        )
        # Convert string profileID to ObjectId
        profile_ids = [ObjectId(x.get("profile_id", "")) for x in profile_ids]

        p = (
            self.get_collection_handle()
            .find({"_id": {"$in": profile_ids}})
            .sort("date_created", pymongo.DESCENDING)
        )

        return cursor_to_list_str(p)

    def get_name(self, profile_id):
        p = self.get_record(profile_id)
        if type(p) != InvalidId:
            return p.get("title", "")
        else:
            return "Profile does not exist"

    def get_description_by_title(self, title):
        # Get description by exact title
        record = self.get_collection_handle().find_one(
            {"title": title}, {"_id": 0, "description": 1}
        )

        if record:
            return record.get("description", "")
        else:
            return "Profile by that title does not exist"

    def get_user_full_name_by_id(self, profile_id, is_shared=False):
        try:
            if is_shared:
                shared_groups = handle_dict['group'].find(
                    {'shared_profile_ids': ObjectId(profile_id)}
                )
                names = []
                for group in shared_groups:
                    member_ids = group.get('member_ids', [])
                    for member_id in member_ids:
                        try:
                            user = User.objects.get(pk=int(member_id))
                            if user.groups.filter(name='data_managers').exists():
                                continue  # Skip data managers
                            names.append(f'{user.first_name} {user.last_name}')
                        except ObjectDoesNotExist:
                            continue
                # List of names — joined using the 'format_list_with_and' filter in the template
                return names
            else:
                profile = self.get_record(profile_id)
                if isinstance(profile, InvalidId) or not profile:
                    logger.error(f"Profile with ID {profile_id} does not exist.")
                    return ''
                try:
                    user = User.objects.get(pk=profile.get('user_id', 0))
                    return f'{user.first_name} {user.last_name}'
                except ObjectDoesNotExist as e:
                    logger.error(
                        f"User with ID {profile.get('user_id', 0)} does not exist: {str(e)}"
                    )
                    return ''
        except Exception as e:
            logger.error(f"Error in 'get_user_full_name_by_id': {str(e)}")
            return ''

    def get_by_title(self, title):
        p = self.get_collection_handle().find({"title": title}, {"_id": 1})
        return cursor_to_list(p)

    def get_profile_by_sequencing_centre(
        self, sequencing_centre, getProfileIDOnly=False
    ):
        projection = {"_id": 1} if getProfileIDOnly else dict()
        p = self.get_collection_handle().find(
            {'sequencing_centre': {'$in': [sequencing_centre]}}, projection
        )
        return cursor_to_list(p)

    def get_collections_blocking_profile_deletion(self, profile_id):
        # Return the names of the MongoDB database collections
        # that still have records for a profile
        condition = {'profile_id': profile_id}
        return [
            name
            for name, collection in handle_dict.items()
            if name not in COLLECTIONS_NOT_BLOCKING_PROFILE_DELETION
            and collection.count_documents(condition, limit=1) > 0
        ]

    def validate_and_delete(self, profile_id):
        '''Check if any object reference a profile.
        Profiles can only be deleted if no other database collection, excluding
        what is listed in `COLLECTIONS_NOT_BLOCKING_PROFILE_DELETION` above,
        has records that are associated with it.

        Returns feedback for the page: an 'error' status when the profile
        cannot be deleted, a 'warning' status when it was deleted but its
        profile type's post-delete action (e.g. removing an EDP profile's
        Sapio project) did not complete, otherwise a 'success' status.
        '''
        if self.get_collections_blocking_profile_deletion(profile_id):
            return {'status': 'error', 'message': 'Profile could not be removed.'}

        rec = self.get_record(profile_id)

        # Delete the profile
        self.get_collection_handle().delete_one({'_id': ObjectId(profile_id)})

        # Delete 'person' records associated with the profile since a `person`
        # record is created based on a profile ID each time a profile is created
        handle_dict['person'].delete_many({'profile_id': profile_id})

        feedback = {'status': 'success', 'message': 'Profile deleted!'}
        profile_type_def = ProfileType.objects.filter(type=rec["type"]).first()

        if profile_type_def:
            post_action = profile_type_def.post_delete_action
            if post_action:
                index = post_action.rfind(".")
                provider = post_action[0:index]
                method = post_action[index + 1 :]
                result = getattr(get_class(provider), method)(rec)
                # The profile has already been deleted so a failed post-delete
                # action is displayed as a warning rather than an error
                if result and result.get('status', 'success') != 'success':
                    feedback = {
                        'status': 'warning',
                        'message': result.get('message', '')
                        or 'Profile was deleted but, some follow-up tasks could not be completed.',
                    }

        return feedback

    def validate_record(self, auto_fields=dict(), validation_result=dict(), **kwargs):
        """
        validates record. useful before CRUD actions
        :param auto_fields:
        :param validation_result:
        :param kwargs:
        :return:
        """
        if (
            validation_result.get("status", "success") == "error"
        ):  # no need continuing with validation, propagate error
            return super(Profile, self).validate_record(
                auto_fields, result=validation_result, **kwargs
            )
        local_result = dict(status="success", message="")

        profile_id = kwargs.get("target_id", "")
        is_error_found = False
        profile_type = auto_fields.get("copo.profile.type", "")

        if profile_id:
            profile = self.get_record(profile_id)
            if not profile:
                local_result["message"] = "Record not found"
                is_error_found = True
            elif profile and profile.get("type", "") != profile_type:
                local_result["message"] = (
                    "It is not possible to modify the profile type"
                )
                is_error_found = True
        if is_error_found:
            local_result["status"] = "error"
            return super(Profile, self).validate_record(
                auto_fields, validation_result=local_result, **kwargs
            )

        schema = self.get_component_schema(profile_type=profile_type)
        for f in schema:
            # Fields left out of the profile form aren't sent with it so, they
            # are checked by whatever sets them (e.g. a profile type's pre-save action)
            if not f.get("show_in_form", True):
                continue
            field = f.get("id", "").split(".")[-1]
            label = f.get("label", field)
            field_value = auto_fields.get(f.get("id", ""), "")

            if f.get("required", "false") == "true":
                if not field_value:
                    local_result["message"] = (
                        "Missing required field: " + label + " " + field
                    )
                    is_error_found = True
                    break
            if field == "title" and len(field_value) < PROFILE_TITLE_MIN_LENGTH:
                local_result["message"] = (
                    f"Profile title must be at least {PROFILE_TITLE_MIN_LENGTH} characters."
                )
                is_error_found = True
                break
            if (
                field == "description"
                and len(field_value) < PROFILE_DESCRIPTION_MIN_LENGTH
            ):
                local_result["message"] = (
                    f"Profile description must be at least {PROFILE_DESCRIPTION_MIN_LENGTH} characters."
                )
                is_error_found = True
                break
            if f.get("is_unique", False):
                result = self.get_collection_handle().find(
                    {field: field_value}, {"_id": 1}
                )
                if result:
                    profile_with_same_titles = cursor_to_list(result)
                    if profile_with_same_titles:
                        if not profile_id or ObjectId(
                            profile_id
                        ) != profile_with_same_titles[0].get("_id", ""):
                            # status = "error"
                            local_result["message"] = (
                                f"Record already exist with {field}: {field_value}"
                            )

                            is_error_found = True
                            break
            if f.get("type", "string") == "string":
                regex = f.get("regex", str())
                if regex and field_value and not re.match(regex, field_value):
                    error_message = f.get("error_message") or f"{label}: Invalid value. It should be in the format {regex}"
                    local_result["message"] = error_message
                    is_error_found = True
                    break

        '''
        locus_tags = auto_fields["copo.profile.ena_locus_tags"]
        if not is_error_found and locus_tags:
            regex = "^[A-Z][A-Z0-9]{2,11}(,[A-Z][A-Z0-9]{2,11})*$"
            if not re.match(regex, locus_tags):
                local_result["message"] = "ENA locus tag format error : It should start with a captial letter and follow by 2 to 11 captial letters or digits"
                is_error_found = True
            elif not profile_id:
                local_result["status"] = "warning"
                local_result["message"] = "ENA locus tag will be submitted to ENA with the READ submission"
        '''
        if is_error_found:
            local_result["status"] = "error"
        return super(Profile, self).validate_record(
            auto_fields, validation_result=local_result, **kwargs
        )

    def get_component_schema(self, **kwargs):
        result = list()
        profile_type = kwargs.get("profile_type", "")
        schema = super(Profile, self).get_component_schema()
        for f in schema:
            # Filter schema based on manfest type and manifest version
            f_specifications = f.get("specifications", "")

            if f.get("id", "") == "copo.profile.type":
                f["default_value"] = profile_type
            if not f_specifications:
                result.append(f)
            elif profile_type in f_specifications:
                result.append(f)
        return result
