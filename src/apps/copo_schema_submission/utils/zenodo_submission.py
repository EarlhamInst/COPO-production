import datetime
import os
from io import BytesIO

from bson import regex

from common.dal.copo_da import DataFile, EnaFileTransfer
from common.dal.schema_da import SchemaRecords, Schemas
from common.dal.submission_da import Submission
from common.repositories.zenodo.deposition import ZenodoDeposition
from common.schemas.schema_handlers.registry import SchemaClassType, get_schema_class
from common.utils.helpers import get_not_deleted_flag
from common.utils.logger import logger
from common.utils.notifications import notify_schema_status


def process_pending_submission_zendo():
    submissions = Submission().get_pending_submission(
        repository="zenodo", component="study"
    )
    if not submissions:
        return

    for sub in submissions:

        accession_map = {}
        new_accessions = []
        study_accessions = sub.get("accessions", {}).get("study", [])
        for item in study_accessions:
            accession_map[item["study_id"]] = item

        for study_id in sub["study"]:
            notify_schema_status(
                data={"profile_id": sub["profile_id"]},
                msg=f"Submitting {study_id} to zenodo...",
                action="info",
                html_id="submission_info",
            )

            schema_record = SchemaRecords.find_record(
                {
                    "profile_id": sub["profile_id"],
                    "study_id": study_id,
                    "deleted": get_not_deleted_flag(),
                },
                {"schema_name": 1, "checklist_id": 1, "components": 1},
            )
            # generate the manifest for submission
            if not schema_record:
                msg = f"Missing record for study: {study_id}"
                logger.error(msg)
                notify_schema_status(
                    data={"profile_id": sub["profile_id"]},
                    msg=msg,
                    action="error",
                    html_id="submission_info",
                )
                Submission().remove_component_from_submission(
                    sub_id=str(sub["_id"]), component="study", component_ids=[study_id]
                )
                continue

            schema_components = schema_record.get("components", {})

            studies = schema_components.get("study", [])
            if not studies:
                msg = f"Missing study: {study_id}"
                logger.error(msg)
                notify_schema_status(
                    data={"profile_id": sub["profile_id"]},
                    msg=msg,
                    action="error",
                    html_id="submission_info",
                )
                Submission().remove_component_from_submission(
                    sub_id=str(sub["_id"]), component="study", component_ids=[study_id]
                )
                continue
            study = studies[0]

            schemas = (
                Schemas()
                .get_collection_handle()
                .find_one({"name": schema_record["schema_name"]})
            )
            bytesstring = BytesIO()
            # bytesstring.getvalue()
            get_schema_class(
                schema_record["schema_name"], SchemaClassType.HANDLER
            )().write_manifest(
                schema_definition=schemas,
                checklist_id=schema_record["checklist_id"],
                schema_record=schema_record,
                file_path=bytesstring,
            )

            schemas = Schemas().get_schema(
                schema_name=schema_record["schema_name"],
                schemas=dict(),
                target_id=schema_record["checklist_id"],
            )
            files = Schemas().get_all_files(
                schema_record=schema_record, schemas=schemas, repository='zenodo'
            )
            local_path = [regex.Regex(f'{x}$') for x in files]
            projection = {
                '_id': 0,
                'local_path': 1,
                'status': 1,
                'is_archived': 1,
                'profile_id': 1,
            }
            filter = dict()
            filter['local_path'] = {'$in': local_path}
            filter['profile_id'] = sub["profile_id"]

            enaFiles = EnaFileTransfer().get_all_records_columns(
                filter_by=filter, projection=projection
            )
            datafiles = DataFile().get_all_records_columns(
                filter_by={
                    "profile_id": sub["profile_id"],
                    "file_name": {"$in": files},
                },
                projection={"_id": 0, "file_name": 1, "file_hash": 1},
            )

            file_locations_map = {
                os.path.basename(enaFile["local_path"]): enaFile["local_path"]
                for enaFile in enaFiles
            }
            file_hash_map = {
                datafile["file_name"]: datafile["file_hash"] for datafile in datafiles
            }

            creators = [{"name": "COPO", "affiliation": "EI"}]
            for person in schema_components.get("person", []):
                if person.get("givenName", "") and person.get("familyName", ""):
                    creators.append(
                        {
                            "name": f"{person['givenName']} {person['familyName']}",
                            "affiliation": person.get("institution", ""),
                            "orcid": person.get("orcid", ""),
                        }
                    )

                else:
                    logger.error(
                        f"Missing first name or last name for person: {person}"
                    )

            zenodo_data = {
                "metadata": {
                    "title": study.get("title", study_id),
                    "upload_type": "dataset",
                    # "image_type": "photo",
                    "access_right": "open",
                    "description": study.get("description", study_id),
                    "license": study.get("licence", "CC0-1.0"),
                    "creators": creators,
                    # "embargo_date":  (datetime.datetime.now() + datetime.timedelta(days=2*365)).strftime("%Y-%m-%d"),
                    "keywords": [study_id, "COPO broker"],
                },
            }

            accession = accession_map.get(study_id, {})
            deposition_id = ""
            changed_files = []
            try:
                if not accession:
                    deposition = ZenodoDeposition().create(deposition=zenodo_data)
                    new_accessions.append(
                        {"study_id": study_id, "deposition_id": deposition["id"]}
                    )
                    deposition_id = deposition["id"]
                    changed_files = list(file_locations_map.values())

                else:
                    deposition = ZenodoDeposition().open_for_editing(
                        _id=accession["deposition_id"]
                    )
                    deposition_id = deposition["id"]
                    if str(deposition_id) != str(accession["deposition_id"]):
                        # The published deposition has a new version to edit
                        Submission().update_component_submission_accession(
                            profile_id=sub["profile_id"],
                            repository="zenodo",
                            component="study",
                            identifier="study_id",
                            accession={
                                "study_id": study_id,
                                "deposition_id": deposition_id,
                            },
                        )
                    deposition = ZenodoDeposition().update(
                        _id=deposition_id, deposition=zenodo_data
                    )
                    uploaded_files = deposition.get("files", [])
                    changed_files_name = set(file_locations_map.keys()) - {
                        file["filename"] for file in uploaded_files
                    }

                    for file in uploaded_files:
                        if file.get("filename", "") not in files:
                            ZenodoDeposition().delete_file(
                                _id=deposition_id, file_id=file["id"]
                            )
                        elif file.get("checksum", "") != file_hash_map.get(
                            file["filename"], ""
                        ):
                            changed_files_name.add(file["filename"])
                    changed_files.extend(
                        [file_locations_map[file] for file in changed_files_name]
                    )

                ZenodoDeposition().upload_files(
                    bucket_link=deposition.get("links", {}).get("bucket", ""),
                    files=changed_files,
                    bytesstring=bytesstring,
                )
            except Exception as e:
                logger.exception(e)
                msg = f"Problem submitting {study_id} to Zenodo: {str(e)}"
                notify_schema_status(
                    data={"profile_id": sub["profile_id"]},
                    msg=msg,
                    action="error",
                    html_id="submission_info",
                )

                # Record the failed submission to Zenodo by recording
                # the error on the study and setting the status to 'pending'
                try:
                    SchemaRecords().update_component_status(
                        id=str(schema_record["_id"]),
                        component="study",
                        identifier="study_id",
                        identifier_value=study_id,
                        repository="zenodo",
                        status_column_value={"status": "pending", "error": msg},
                    )
                except Exception:
                    logger.exception(
                        f"Failed to reset the Zenodo status for study_id={study_id}"
                    )
                Submission().remove_component_from_submission(
                    sub_id=str(sub["_id"]), component="study", component_ids=[study_id]
                )
                continue

            SchemaRecords().update_component_status(
                id=schema_record["_id"],
                component="study",
                identifier="study_id",
                identifier_value=study_id,
                repository="zenodo",
                status_column_value={
                    "status": "accepted",
                    "state": deposition["state"],
                    "accession": str(deposition["id"]),
                    "doi": deposition.get("doi", ""),
                    "error": "",
                },
            )
            Submission().remove_component_from_submission(
                sub_id=str(sub["_id"]), component="study", component_ids=[study_id]
            )

            notify_schema_status(
                data={"profile_id": sub["profile_id"]},
                msg=f"{study_id} has been submitted to Zenodo.",
                action="success",
                html_id="submission_info",
            )
            notify_schema_status(
                data={"profile_id": sub["profile_id"]},
                msg="",
                action="refresh_table",
                html_id="submission_info",
            )

        Submission().add_component_submission_accession(
            sub_id=str(sub["_id"]), component="study", accessions=new_accessions
        )


def publish_zendo(profile_id, deposition_id, schema_record):
    """
    Publishes a submission to Zenodo.
    :param submission_id: The ID of the submission.
    :param deposition_id: The deposition_id information.
    :param schema_record: The study's record.
    """
    notify_schema_status(
        data={"profile_id": schema_record["profile_id"]},
        msg=f"Publishing {schema_record['study_id']} to zenodo...",
        action="info",
        html_id="submission_info",
    )

    result = {}
    repository = "zenodo"
    try:
        deposition = ZenodoDeposition().read(_id=deposition_id)
        if deposition.get("state", "") == "done":
            msg = f"{schema_record['study_id']} has been already published to Zenodo."
            logger.log(msg)
            notify_schema_status(
                data={"profile_id": profile_id},
                msg=msg,
                action="info",
                html_id="submission_info",
            )
            return {
                "status": "success",
                "message": msg,
                "doi": deposition.get("doi", ""),
            }
        deposition = ZenodoDeposition().publish(_id=deposition_id)
        SchemaRecords().update_component_status(
            id=schema_record["_id"],
            component="study",
            identifier="study_id",
            identifier_value=schema_record["study_id"],
            repository=repository,
            status_column_value={
                "status": "published",
                "state": deposition["state"],
                "accession": str(deposition["id"]),
                "doi": deposition.get("doi", ""),
                "embargo_date": deposition.get("metadata", {}).get("embargo_date", ""),
            },
        )
        new_accession = {
            "study_id": schema_record["study_id"],
            "deposition_id": deposition["id"],
            "doi": deposition.get("doi", ""),
        }
        Submission().update_component_submission_accession(
            profile_id=profile_id,
            repository=repository,
            component="study",
            identifier="study_id",
            accession=new_accession,
        )
        result = {
            "status": "success",
            "message": f"{schema_record['study_id']} has been published to Zenodo.",
            "doi": deposition.get("doi", ""),
        }
    except Exception as e:
        msg = f"Cannot publish to zenodo: {str(e)}"
        logger.error(msg)
        logger.exception(e)
        result = {"status": "error", "message": msg}
    return result
