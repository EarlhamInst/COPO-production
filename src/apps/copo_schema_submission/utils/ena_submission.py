import tempfile

import pandas as pd
from django.contrib.auth.models import User

from common.dal.schema_da import SchemaRecords, Schemas
from common.dal.submission_da import ACCOUNT_FIELDS, Submission
from common.lookup.copo_enums import Loglvl
from common.repositories.ena import accounts as ena_accounts
from common.repositories.ena import receipts as ena_receipts
from common.repositories.ena.annotation_files import get_annotation_id_from_alias
from common.repositories.ena.submission import EnaSubmissionHelper
from common.utils.helpers import get_env, get_not_deleted_flag
from common.utils.logger import logger

ena_service = get_env('ENA_SERVICE')
pass_word = get_env('WEBIN_USER_PASSWORD')
user_token = get_env('WEBIN_USER').split("@")[0]
webin_user = get_env('WEBIN_USER')
webin_domain = get_env('WEBIN_USER').split("@")[1]
ena_v2_service_async = get_env("ENA_V2_SERVICE_ASYNC")


def _reset_study_status_on_failure(schema_record, study_id, repository, error_msg):
    """Reset a study's status from 'processing' back to 'pending' after a submission failure."""
    if schema_record:
        try:
            SchemaRecords().update_component_status(
                id=str(schema_record["_id"]),
                component="study",
                identifier="study_id",
                identifier_value=study_id,
                repository=repository,
                status_column_value={"status": "pending", "error": error_msg},
            )
        except Exception:
            logger.exception(f"Failed to reset study status for study_id={study_id}")


def _resolve_study_credentials(sub, schema_record):
    '''Resolve the Webin credentials of the account to submit a study from.

    Each study of a profile can have its own account: the one that registered it, or
    for a new study, that of the user who submitted it.
    '''
    studies = schema_record.get('components', {}).get('study') or [{}]
    return ena_accounts.resolve(
        {**sub, **(schema_record.get('ena_submitter') or {})},
        study=studies[0].get('accession_ena') or '',
    )


def process_pending_submission_ena():
    repository = "ena"
    submissions = Submission().get_pending_submission(
        repository=repository, component="study"
    )
    if not submissions:
        return

    for sub in submissions:

        ena_submission_helper = EnaSubmissionHelper(
            profile_id=sub["profile_id"], submission_id=str(sub["_id"])
        )

        for study_id in sub["study"]:
            schema_record = None
            try:
                logger.submission(
                    f"Processing submission for study: {study_id}",
                    submission_id=str(sub["_id"]),
                )

                schema_record = SchemaRecords.find_record(
                    {
                        "profile_id": sub["profile_id"],
                        "study_id": study_id,
                        "deleted": get_not_deleted_flag(),
                    },
                    {
                        "schema_name": 1,
                        "checklist_id": 1,
                        "study_id": 1,
                        "components": 1,
                        "ena_submitter": 1,
                    },
                )
                # generate the manifest for submission
                if not schema_record:
                    msg = f"Missing record for study: {study_id}"
                    ena_submission_helper.logging_error(msg)
                    Submission().remove_component_from_submission(
                        sub_id=str(sub["_id"]),
                        component="study",
                        component_ids=[study_id],
                    )
                    continue

                schema_components = schema_record.get("components", {})

                studies = schema_components.get("study", [])
                if not studies:
                    msg = f"Missing study: {study_id}"
                    ena_submission_helper.logging_error(msg)
                    Submission().remove_component_from_submission(
                        sub_id=str(sub["_id"]),
                        component="study",
                        component_ids=[study_id],
                    )
                    continue

                try:
                    credentials = _resolve_study_credentials(sub, schema_record)
                except ena_accounts.EnaAccountError as e:
                    ena_submission_helper.logging_error(str(e))
                    _reset_study_status_on_failure(
                        schema_record, study_id, repository, str(e)
                    )
                    Submission().remove_component_from_submission(
                        sub_id=str(sub['_id']),
                        component='study',
                        component_ids=[study_id],
                    )
                    continue
                ena_submission_helper = EnaSubmissionHelper(
                    profile_id=sub['profile_id'],
                    submission_id=str(sub['_id']),
                    credentials=credentials,
                )

                output_location = tempfile.mkdtemp()

                context = ena_submission_helper.get_submission_xml(output_location)

                if context['status'] is False:
                    msg = context.get("message", str())
                    ena_submission_helper.logging_error(msg)
                    _reset_study_status_on_failure(
                        schema_record, study_id, repository, msg
                    )
                    Submission().remove_component_from_submission(
                        sub_id=str(sub["_id"]),
                        component="study",
                        component_ids=[study_id],
                    )
                    continue

                submission_xml_path = context['value']

                context = ena_submission_helper.get_edit_submission_xml(
                    output_location, submission_xml_path
                )
                if context['status'] is False:
                    msg = context.get("message", str())
                    ena_submission_helper.logging_error(msg)
                    _reset_study_status_on_failure(
                        schema_record, study_id, repository, msg
                    )
                    Submission().remove_component_from_submission(
                        sub_id=str(sub["_id"]),
                        component="study",
                        component_ids=[study_id],
                    )
                    continue

                modify_submission_xml_path = context['value']
                schema_name = schema_record["schema_name"]
                schemas = Schemas().get_schema(
                    schema_name=schema_name,
                    schemas=dict(),
                    target_id=schema_record["checklist_id"],
                )
                term_mapping = Schemas().get_term_mapping(schema_name=schema_name)

                submission_repository_df = Schemas().get_submission_repository(
                    schema_name=schema_name
                )
                submission_repository_component_map = submission_repository_df.to_dict(
                    'index'
                )
                submission_components = {}
                for (
                    component,
                    repositories,
                ) in submission_repository_component_map.items():
                    if repository in repositories and repositories[repository]:
                        submission_components[repositories[repository]] = component

                study_component_schema = schemas.get("study", {})
                rename_columns = {
                    field["term_name"]: term_mapping[field["copo_name"]].get(
                        "ENA", field["term_name"]
                    )
                    for field in study_component_schema
                    if field["copo_name"] and field["copo_name"] in term_mapping
                }
                study_component_df = pd.DataFrame.from_records(studies)
                study_component_df = study_component_df.astype(object).fillna("")
                study_component_df = study_component_df.rename(columns=rename_columns)
                study = study_component_df.to_dict('records')[0]

                # submit study to ena
                context = ena_submission_helper.register_project(
                    submission_xml_path=submission_xml_path,
                    modify_submission_xml_path=modify_submission_xml_path,
                    study=study,
                    schema_record_id=schema_record["_id"],
                )
                Submission().remove_component_from_submission(
                    sub_id=str(ena_submission_helper.submission_id),
                    component="study",
                    component_ids=[study["study_id"]],
                )

                if context['status'] is False:
                    # Status already set to 'rejected' inside register_project(); no further reset needed.
                    continue

                # submit run to ena
                if "read" in submission_components:
                    read = schema_components.get(submission_components["read"], [])
                    if read:
                        schema_record = SchemaRecords.find_record(
                            {
                                "profile_id": sub["profile_id"],
                                "study_id": study_id,
                                "deleted": get_not_deleted_flag(),
                            },
                            {
                                "schema_name": 1,
                                "checklist_id": 1,
                                "study_id": 1,
                                "components": 1,
                            },
                        )
                        file_component_df, identifier_map, ena_file_columns = (
                            _prepare_file_submission(
                                schema_record=schema_record,
                                file_component_name=submission_components["read"],
                            )
                        )
                        context = ena_submission_helper.register_files(
                            submission_xml_path=submission_xml_path,
                            modify_submission_xml_path=modify_submission_xml_path,
                            component_df=file_component_df,
                            identifier_map=identifier_map,
                            schema_record=schema_record,
                            file_component_name=submission_components["read"],
                            file_columns=ena_file_columns,
                        )

                        # submit assembly to ena
                        if context['status']:
                            schema_record = None
                            if "assembly" in submission_components:
                                assembly = schema_components.get(
                                    submission_components["assembly"], []
                                )
                                if assembly:
                                    if schema_record is None:
                                        schema_record = SchemaRecords.find_record(
                                            {
                                                "profile_id": sub["profile_id"],
                                                "study_id": study_id,
                                                "deleted": get_not_deleted_flag(),
                                            },
                                            {
                                                "schema_name": 1,
                                                "checklist_id": 1,
                                                "study_id": 1,
                                                "components": 1,
                                            },
                                        )
                                    (
                                        assembly_component_data_df,
                                        assembly_run_ref_data_df,
                                        assembly_file_data_df,
                                        parent_map,
                                    ) = _prepare_analysis_submission(
                                        schema_record=schema_record,
                                        component_name=submission_components[
                                            "assembly"
                                        ],
                                        is_assembly=True,
                                    )
                                    context = ena_submission_helper.register_assembly(
                                        identifier=identifier_map[
                                            submission_components["assembly"]
                                        ],
                                        assembly_component_data_df=assembly_component_data_df,
                                        assembly_run_ref_data_df=assembly_run_ref_data_df,
                                        assembly_file_data_df=assembly_file_data_df,
                                        parent_map=parent_map,
                                        schema_record_id=schema_record["_id"],
                                    )

                            if "sequencing_annotation" in submission_components:
                                annotation = schema_components.get(
                                    submission_components["sequencing_annotation"], []
                                )
                                if annotation:
                                    if schema_record is None:
                                        schema_record = SchemaRecords.find_record(
                                            {
                                                "profile_id": sub["profile_id"],
                                                "study_id": study_id,
                                                "deleted": get_not_deleted_flag(),
                                            },
                                            {
                                                "schema_name": 1,
                                                "checklist_id": 1,
                                                "study_id": 1,
                                                "components": 1,
                                            },
                                        )
                                    (
                                        sequencing_annotation_component_data_df,
                                        sequencing_annotation_run_ref_data_df,
                                        sequencing_annotation_file_data_df,
                                        parent_map,
                                    ) = _prepare_analysis_submission(
                                        schema_record=schema_record,
                                        component_name=submission_components[
                                            "sequencing_annotation"
                                        ],
                                    )
                                    context = ena_submission_helper.register_sequencing_annotation(
                                        analysis_run_ref_data_df=sequencing_annotation_run_ref_data_df,
                                        analysis_file_data_df=sequencing_annotation_file_data_df,
                                        analysis_component_data_df=sequencing_annotation_component_data_df,
                                        identifier=identifier_map[
                                            submission_components[
                                                "sequencing_annotation"
                                            ]
                                        ],
                                        parent_map=parent_map,
                                        schema_record_id=str(schema_record["_id"]),
                                        analysis_component_name=submission_components[
                                            "sequencing_annotation"
                                        ],
                                    )

                # Submit decoupled sequence annotations
                if 'decoupled_annotation' in submission_components:
                    decoupled_component_name = submission_components[
                        'decoupled_annotation'
                    ]
                    if schema_components.get(decoupled_component_name):
                        decoupled_schema_record = SchemaRecords.find_record(
                            {
                                'profile_id': sub['profile_id'],
                                'study_id': study_id,
                                'deleted': get_not_deleted_flag(),
                            },
                            {
                                'schema_name': 1,
                                'checklist_id': 1,
                                'study_id': 1,
                                'components': 1,
                            },
                        )
                        decoupled_data_df, decoupled_identifier = (
                            _prepare_decoupled_annotation_submission(
                                schema_record=decoupled_schema_record,
                                component_name=decoupled_component_name,
                            )
                        )
                        ena_submission_helper.register_decoupled_annotation(
                            identifier=decoupled_identifier,
                            component_data_df=decoupled_data_df,
                            schema_record_id=str(decoupled_schema_record['_id']),
                            component_name=decoupled_component_name,
                        )

                ena_submission_helper.push_action(
                    message="Submission done", action="success"
                )
                ena_submission_helper.push_action(message="", action="refresh_table")

            except Exception as e:
                logger.exception(e)
                _reset_study_status_on_failure(
                    schema_record, study_id, repository, str(e)
                )
                Submission().remove_component_from_submission(
                    sub_id=str(sub["_id"]), component="study", component_ids=[study_id]
                )


def _prepare_decoupled_annotation_submission(
    schema_record, component_name='sequencing_annotation_gff3_file'
):
    # Return a reads manifest's (under Biodata profiles) decoupled annotation rows and their identifier column.
    schemas = Schemas().get_schema(
        schema_name=schema_record.get('schema_name', ''),
        schemas=dict(),
        target_id=schema_record.get('checklist_id', ''),
    )
    identifier_map, _ = Schemas().get_key_map(schemas=schemas)
    identifier = identifier_map.get(component_name, '')

    components = schema_record.get('components', {})
    rows = components.get(component_name, [])
    studies = components.get('study', [])
    study_accession = studies[0].get('accession_ena', '') if studies else ''
    if not rows:
        return pd.DataFrame(), identifier
    if not study_accession:
        logger.error(
            f"Missing study accession for decoupled annotation submission: {schema_record.get('study_id', 'Unknown')}"
        )
        return pd.DataFrame(), identifier

    component_data_df = pd.DataFrame.from_records(rows).astype(object).fillna('')
    component_data_df['study_accession'] = study_accession
    return component_data_df, identifier


def _prepare_analysis_submission(
    schema_record, component_name="sequencing_annotation", is_assembly=False
):
    # get info from the components: sequencing_annotation, sequencing_annotation_run_ref[run accession / experiment accession], sequencing_annotation_file
    checklist_id = schema_record.get("checklist_id", "")
    schema_name = schema_record.get("schema_name", "")
    components = schema_record.get("components", {})

    schemas = Schemas().get_schema(
        schema_name=schema_name, schemas=dict(), target_id=checklist_id
    )
    term_mapping = Schemas().get_term_mapping(schema_name=schema_name)

    identifier_map, foreign_key_map = Schemas().get_key_map(schemas=schemas)
    parent_map = Schemas().get_parent_map(foreign_key_map)
    child_map = Schemas().get_child_map(foreign_key_map)
    analysis_component_data = components.get(component_name, [])
    if not analysis_component_data:
        return pd.DataFrame(), pd.DataFrame(), pd.DataFrame(), dict()
    analysis_component_data_df = pd.DataFrame.from_records(analysis_component_data)

    # drop rows where accession_ena is not empty (only for assembly)
    if is_assembly:
        analysis_component_data_df = analysis_component_data_df.drop(
            analysis_component_data_df[
                analysis_component_data_df["accession_ena"] != ""
            ].index
        )

    analysis_component_schema = schemas[component_name]
    analysis_component_schema_df = pd.DataFrame.from_records(analysis_component_schema)
    analysis_component_schema_df = analysis_component_schema_df.astype(object).fillna(
        ""
    )

    schema_columns = analysis_component_data_df.columns[
        analysis_component_data_df.columns.isin(
            analysis_component_schema_df["term_name"].tolist() + ["accession_ena"]
        )
    ]
    rename_columns = {
        field["term_name"]: term_mapping[field["copo_name"]].get(
            "ENA", field["term_name"]
        )
        for field in analysis_component_schema
        if field["copo_name"] and field["copo_name"] in term_mapping
    }
    analysis_component_data_df = analysis_component_data_df.astype(object).fillna("")
    analysis_component_data_df = analysis_component_data_df[schema_columns]
    analysis_component_data_df = analysis_component_data_df.rename(
        columns=rename_columns
    )
    child_component_data_df_map = dict()

    # get study accession_ena and biosampleAccession
    study_component_data = components.get("study", [])
    study_accession = study_component_data[0].get("accession_ena", "")
    if not study_accession:
        logger.error(
            f"Missing study accession for submission: {schema_record.get('study_id', 'Unknown')}"
        )
        return pd.DataFrame(), pd.DataFrame(), pd.DataFrame(), dict()

    sample_component_data = components.get("sample", [])
    sample_component_data_df = pd.DataFrame.from_records(sample_component_data)
    sample_component_data_df = sample_component_data_df.astype(object).fillna("")
    sample_component_data_df = sample_component_data_df[
        [identifier_map["sample"], "biosampleAccession"]
    ]
    analysis_component_data_df = analysis_component_data_df.merge(
        sample_component_data_df,
        left_on=parent_map[component_name]["sample"],
        right_on=identifier_map["sample"],
        how="left",
    )
    analysis_component_data_df["study_accession"] = study_accession

    for component, child_foreign_key in child_map[component_name].items():
        child_component_data = components.get(component, [])
        if not child_component_data:
            continue
        child_component_schema = schemas.get(component, {})
        if not child_component_schema:
            logger.error(
                f"Missing schema for component {component} in submission: {schema_record.get('study_id', 'Unknown')}"
            )
            continue
        child_component_schema_df = pd.DataFrame.from_records(child_component_schema)
        child_component_schema_df = child_component_schema_df.astype(object).fillna("")
        child_component_data_df = pd.DataFrame.from_records(child_component_data)
        schema_columns = child_component_data_df.columns[
            child_component_data_df.columns.isin(
                child_component_schema_df["term_name"].tolist()
            )
        ]
        rename_columns = {
            field["term_name"]: term_mapping[field["copo_name"]].get(
                "ENA", field["term_name"]
            )
            for field in analysis_component_schema
            if field["copo_name"] and field["copo_name"] in term_mapping
        }
        child_component_data_df = child_component_data_df.astype(object).fillna("")
        child_component_data_df = child_component_data_df[schema_columns]
        child_component_data_df = child_component_data_df.rename(columns=rename_columns)
        if component not in [f"{component_name}_run_ref", f"{component_name}_file"]:
            analysis_component_data_df = analysis_component_data_df.merge(
                child_component_data_df,
                left_on=["study_id", identifier_map[component_name]],
                right_on=["study_id", child_foreign_key],
                how="left",
            )
        else:
            child_component_data_df_map[component] = child_component_data_df

    analysis_run_ref_data_df = child_component_data_df_map.get(
        f"{component_name}_run_ref", pd.DataFrame()
    )
    analysis_file_data_df = child_component_data_df_map.get(
        f"{component_name}_file", pd.DataFrame()
    )

    for parent_component_name, referenced_key in parent_map[
        f"{component_name}_run_ref"
    ].items():
        if parent_component_name in ["study", component_name]:
            continue
        parent_component_data = components.get(parent_component_name, [])
        parent_component_data_df = pd.DataFrame.from_records(parent_component_data)

        analysis_run_ref_data_df = analysis_run_ref_data_df.merge(
            parent_component_data_df,
            left_on=["study_id", referenced_key],
            right_on=["study_id", identifier_map[parent_component_name]],
            how="left",
        )

    return (
        analysis_component_data_df,
        analysis_run_ref_data_df,
        analysis_file_data_df,
        parent_map,
    )


def merge_parent_component(schema_record, schemas, component_name, component_df):
    checklist_id = schema_record.get("checklist_id", "")
    schema_name = schema_record.get("schema_name", "")

    # schemas = Schemas().get_schema(schema_name=schema_name, target_id=checklist_id)
    term_mapping = Schemas().get_term_mapping(schema_name=schema_name)

    identifier_map, foreign_key_map = Schemas().get_key_map(schemas=schemas)
    parent_map = Schemas().get_parent_map(foreign_key_map)

    component_df = _merge_paranent_data(
        component_df=component_df,
        identifier_map=identifier_map,
        component_name=component_name,
        parent_map=parent_map,
        schema_record=schema_record,
        schemas=schemas,
        term_mapping=term_mapping,
    )
    return component_df


def _prepare_file_submission(schema_record, file_component_name="file"):
    checklist_id = schema_record.get("checklist_id", "")
    schema_name = schema_record.get("schema_name", "")
    components = schema_record.get("components", {})

    schemas = Schemas().get_schema(
        schema_name=schema_name, schemas=dict(), target_id=checklist_id
    )
    term_mapping = Schemas().get_term_mapping(schema_name=schema_name)

    identifier_map, foreign_key_map = Schemas().get_key_map(schemas=schemas)
    parent_map = Schemas().get_parent_map(foreign_key_map)
    file_component_data = components.get(file_component_name, [])
    if not file_component_data:
        return pd.DataFrame(), identifier_map, []
    file_component_df = pd.DataFrame.from_records(file_component_data)
    file_component_df = file_component_df.astype(object).fillna("")
    file_component_schema = schemas.get(file_component_name, {})
    if not file_component_schema:
        logger.error(
            f"Missing schema for {file_component_name} component in submission: {schema_record.get('study_id', 'Unknown')}"
        )
        return pd.DataFrame(), identifier_map, []

    # Fields from the schema that have `term_repository` set as 'ena'
    # and expect data files to be provided
    # NB: Fields can also be referred to as terms
    ena_file_columns = Schemas.get_file_terms(file_component_schema, repository='ena')
    if not ena_file_columns:
        ena_file_columns = ['read_1_file', 'read_2_file']
        logger.log(
            f"No fields in the schema have 'file' as the `term_type` and 'ena' as the `term_repository` for '{schema_name}' "
            f'({file_component_name} component) so, falling back to the expected file fields: {ena_file_columns}'
        )

    # Drop fields that expect data files as well as their file
    # checksum fields because they should not be deposited to ENA
    non_ena_file_columns = [
        term
        for term in Schemas.get_file_terms(file_component_schema)
        if term not in ena_file_columns
    ]
    file_component_df = file_component_df.drop(
        columns=non_ena_file_columns
        + [f'{term}_checksum' for term in non_ena_file_columns],
        errors='ignore',
    )
    file_component_schema_df = pd.DataFrame.from_records(file_component_schema)
    file_component_schema_df = file_component_schema_df.astype(object).fillna("")
    schema_columns = file_component_df.columns[
        file_component_df.columns.isin(
            file_component_schema_df["term_name"].tolist() + ["accession_ena"]
        )
    ]
    rename_columns = {
        field["term_name"]: term_mapping[field["copo_name"]].get(
            "ENA", field["term_name"]
        )
        for field in file_component_schema
        if field["copo_name"] and field["copo_name"] in term_mapping
    }

    file_component_df = file_component_df[schema_columns]

    component_df = _merge_paranent_data(
        component_df=file_component_df,
        identifier_map=identifier_map,
        component_name=file_component_name,
        parent_map=parent_map,
        schema_record=schema_record,
        schemas=schemas,
        term_mapping=term_mapping,
    )
    component_df = component_df.rename(columns=rename_columns)

    # component_df.drop(columns=[identifier_map["file"]], inplace=True, errors='ignore')
    return component_df, identifier_map, ena_file_columns


def _merge_paranent_data(
    component_df,
    identifier_map,
    component_name,
    parent_map,
    schema_record,
    schemas=None,
    term_mapping=None,
):
    for referenced_component, foreign_key in parent_map[component_name].items():
        if referenced_component in ["study", "sample"]:
            continue
        referenced_component_data = schema_record["components"].get(
            referenced_component, []
        )
        if not referenced_component_data:
            continue
        referenced_component_df = pd.DataFrame.from_records(referenced_component_data)
        referenced_component_df = referenced_component_df.astype(object).fillna("")
        referenced_component_df = referenced_component_df.drop(
            columns=["study_id"], errors='ignore'
        )

        referenced_component_schema = schemas.get(referenced_component, {})
        if not referenced_component_schema:
            continue
        referenced_component_schema_df = pd.DataFrame.from_records(
            referenced_component_schema
        )
        referenced_component_schema_df = referenced_component_schema_df.astype(
            object
        ).fillna("")

        schema_columns = referenced_component_df.columns[
            referenced_component_df.columns.isin(
                referenced_component_schema_df["term_name"].tolist()
            )
        ]
        rename_columns = {
            field["term_name"]: term_mapping[field["copo_name"]].get(
                "ENA", field["term_name"]
            )
            for field in referenced_component_schema
            if field["copo_name"] and field["copo_name"] in term_mapping
        }

        referenced_component_df = referenced_component_df[schema_columns]
        referenced_component_df = referenced_component_df.rename(columns=rename_columns)

        component_df = component_df.merge(
            referenced_component_df,
            left_on=foreign_key,
            right_on=identifier_map[referenced_component],
        )
        component_df = component_df.rename(columns=rename_columns)
        component_df = _merge_paranent_data(
            component_df,
            identifier_map,
            referenced_component,
            parent_map,
            schema_record,
            schemas,
            term_mapping=term_mapping,
        )
        component_df = component_df.drop(
            columns=[identifier_map[referenced_component]], errors='ignore'
        )
    return component_df


def release_study(profile_id, schema_record):
    submissions = Submission().get_all_records_columns(
        filter_by={
            "profile_id": profile_id,
            "repository": "ena",
            "deleted": get_not_deleted_flag(),
        },
        projection={
            "_id": 1,
            "profile_id": 1,
            **ACCOUNT_FIELDS,
        },
    )
    if submissions:
        # Only the account that registered the study can release it
        try:
            credentials = _resolve_study_credentials(submissions[0], schema_record)
        except ena_accounts.EnaAccountError as e:
            return {"status": "error", "message": str(e)}
        ena_submission_helper = EnaSubmissionHelper(
            profile_id=profile_id,
            submission_id=str(submissions[0]["_id"]),
            credentials=credentials,
        )
        return ena_submission_helper.release_study(schema_record=schema_record)
    else:
        logger.error(
            f"No submission found for profile_id: {profile_id} in ENA repository."
        )
        return {
            "status": "error",
            "message": "No submission found for the given profile.",
        }


def poll_asyn_analysis_submission_receipt():
    submissions = Submission().get_async_analysis_submission()

    for submission in submissions:
        ena_submission_helper = EnaSubmissionHelper(
            profile_id=submission["profile_id"],
            submission_id=str(submission["_id"]),
        )
        for analysis_sub in submission["analysis_submission"]:
            # Poll from the account the analysis was sent from, which is saved with
            # it. Older ones do not have it, and were sent by the last submitter.
            try:
                credentials = (
                    ena_accounts.credentials_for(analysis_sub["ena_account"])
                    if "ena_account" in analysis_sub
                    else ena_accounts.resolve(submission, study="")
                )
            except ena_accounts.EnaAccountError as e:
                logger.error(f"{analysis_sub['href']} was not polled: {e}")
                continue
            poll_user, poll_password = (
                (credentials["user_token"], credentials["password"])
                if credentials
                else (user_token, pass_word)
            )

            finished, accessions = ena_receipts.poll_receipt(
                analysis_sub["href"],
                poll_user,
                poll_password,
                on_receipt=lambda tree: _handle_submit_receipt(
                    submission=submission, tree=tree, analysis_sub=analysis_sub
                ),
                on_error=ena_submission_helper.logging_error,
            )
            if finished:
                if not accessions:
                    ena_submission_helper.logging_error(
                        f"No accessions found in the receipt for profile: {submission['profile_id']}"
                    )
                    continue
                elif accessions["status"] == "success":
                    msg = "Annotation Submitted"
                    ena_submission_helper.logging_info(msg)

                else:
                    msg = (
                        "Analysis Submission Rejected: <p>" + accessions["msg"] + "</p>"
                    )
                    ena_submission_helper.logging_error(msg)

                Submission().get_collection_handle().update_one(
                    {"_id": submission["_id"]},
                    {"$pull": {"analysis_submission": {"id": analysis_sub["id"]}}},
                )


def _handle_submit_receipt(submission, tree, analysis_sub):
    ena_submission_helper = EnaSubmissionHelper(
        profile_id=submission["profile_id"], submission_id=str(submission["_id"])
    )

    success_status = tree.get('success')
    analysis_ids = []
    if success_status == 'false':
        msg = ""
        for child in tree.iter():
            if child.tag == 'ANALYSIS':
                analysis_ids.append(child.get('alias'))

        error_blocks = tree.find('MESSAGES').findall('ERROR')
        for error in error_blocks:
            msg += error.text + "<br>"
        if not msg:
            msg = "Undefined error"
        status = {"status": "error", "msg": msg}
        # print(status)
        ena_submission_helper.logging_error(msg)
        schema_records = SchemaRecords.find_records(
            filter_by={
                "profile_id": submission["profile_id"],
                "study_id": analysis_sub["study_id"],
                "deleted": get_not_deleted_flag(),
            },
            projection={"_id": 1, "schema_name": 1, "checklist_id": 1, "study_id": 1},
        )

        if not schema_records:
            logger.error(f"Cannot find record for study: {analysis_sub['study_id']}")
            return status

        schemas = Schemas().get_schema(
            schema_name=schema_records[0]["schema_name"],
            schemas=dict(),
            target_id=schema_records[0]["checklist_id"],
        )
        identifier_map = Schemas().get_identifier_map(schemas=schemas)

        for id in analysis_ids:
            analysis_component_id = get_annotation_id_from_alias(id)
            SchemaRecords().update_component_status(
                id=str(schema_records[0]["_id"]),
                component=analysis_sub["component"],
                identifier=identifier_map[analysis_sub["component"]],
                identifier_value=analysis_component_id,
                repository="ena",
                status_column_value={"status": "rejected", "error": msg},
            )

        logger.error(msg)
        return status
    else:
        # retrieve id and update record
        # return get_biosampleId(receipt, sample_id, collection_id)
        return _get_accession(tree, submission, analysis_sub)


def _get_accession(tree, submission, analysis_sub):
    '''parsing ENA sample bundle accessions from receipt and
    storing in sample and submission collection object'''
    # tree = ET.fromstring(receipt)

    status = {"status": "error", "msg": "No accessions found"}
    schema_records = SchemaRecords.find_records(
        filter_by={
            "profile_id": submission["profile_id"],
            "study_id": analysis_sub["study_id"],
            "deleted": get_not_deleted_flag(),
        },
        projection={
            "_id": 1,
            "schema_name": 1,
            "checklist_id": 1,
            "study_id": 1,
            "components": 1,
        },
    )

    if not schema_records:
        logger.error(f"Cannot find study: {analysis_sub['study_id']}")
        return status
    schemas = Schemas().get_schema(
        schema_name=schema_records[0]["schema_name"],
        schemas=dict(),
        target_id=schema_records[0]["checklist_id"],
    )
    identifier_map = Schemas().get_identifier_map(schemas=schemas)

    for child in tree.iter():
        if child.tag == 'ANALYSIS':
            analysis_id = child.get('alias')
            accession = child.get('accession')
            analysis_component_id = get_annotation_id_from_alias(analysis_id)

            status_column_value = {
                "status": "accepted",
                "error": "",
                "accession": accession,
            }
            SchemaRecords().update_component_status(
                id=str(schema_records[0]["_id"]),
                component=analysis_sub["component"],
                identifier=identifier_map[analysis_sub["component"]],
                identifier_value=analysis_component_id,
                repository="ena",
                status_column_value=status_column_value,
                with_child_components=True,
            )

            analysis_accession = dict(accession=accession, alias=analysis_id)
            Submission().get_collection_handle().update_one(
                {"_id": submission["_id"]},
                {
                    "$addToSet": {
                        f"accessions.{analysis_sub['component']}.accession": analysis_accession,
                    }
                },
            )

    status = {"status": "success"}
    return status
