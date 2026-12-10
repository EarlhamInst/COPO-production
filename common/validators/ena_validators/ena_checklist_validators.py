import re
import xml.etree.ElementTree as ET

import requests
from Bio import Entrez
from django.conf import settings

from common.dal.sample_da import Sample
from common.utils.helpers import get_env, notify_frontend
from common.validators.helpers import (
    OntologyLookupUnavailable,
    check_ontology_term,
    check_taxon_ena_submittable,
)
from common.validators.validator import Validator

from .validation_messages import MESSAGES as msg

# check mandatory fields are present in spreadsheet
# check mandatory fields are not empty
# check values are valid: enum, regex
ena_sample_service = get_env("ENA_V1_SAMPLE_SERVICE")
pass_word = get_env('WEBIN_USER_PASSWORD')
user_token = get_env('WEBIN_USER').split("@")[0]
session = requests.Session()
session.auth = (user_token, pass_word)

lg = settings.LOGGER


class MandatoryValuesValidator(Validator):
    def validate(self):
        checklist = self.kwargs.get("checklist", {})
        for key, field in checklist["fields"].items():
            if field.get("mandatory", "") == "mandatory":
                if key not in self.data.columns:
                    self.errors.append(
                        f"Mandatory column <strong>{field['name']}</strong> is missing"
                    )
                    self.flag = False
                else:
                    # isnull()/isna() are aliases of the same check -- only use one,
                    # or a genuinely-null cell gets reported as two separate errors.
                    null_rows = set()
                    null_rows.update(self.data[self.data[key].isnull()].index.tolist())
                    null_rows.update(self.data[self.data[key] == ""].index.tolist())
                    for row in sorted(null_rows):
                        error_msg = msg["missing_value"].format(
                            column_name=field["label"], row=row + 2
                        )
                        self.errors.append(error_msg)
                        self.flag = False
        return self.errors, self.warnings, self.flag, self.kwargs.get("isupdate")


class IncorrectValueValidator(Validator):
    def validate(self):
        checklist = self.kwargs.get("checklist", {})

        biosampleAccessions = Sample(
            profile_id=self.profile_id
        ).get_all_records_columns(
            filter_by={"biosampleAccession": {"$exists": True, "$ne": ""}},
            projection={"biosampleAccession": 1, "SPECIMEN_ID": 1, "TAXON_ID": 1},
        )
        biosampleAccessionsMap = {}
        if biosampleAccessions:
            biosampleAccessionsMap = {
                row["biosampleAccession"]: row for row in biosampleAccessions
            }

        # get all BIOSAMPLEACCESSION_EXT_FIELD from the checklist fields
        biosampleAccession_ext_field_map = {
            key: field
            for key, field in checklist["fields"].items()
            if field.get("type") == "BIOSAMPLEACCESSION_EXT_FIELD"
        }

        for column in self.data.columns:
            if column in checklist["fields"].keys():
                field = checklist["fields"][column]
                type = field.get("type", "")
                i = 1
                for row in self.data[column]:
                    i += 1
                    if row:
                        if type == "TEXT_CHOICE_FIELD":
                            if row not in field.get("choice"):
                                valid_values = field.get("choice", [])
                                valid_values = (
                                    "<ul>"
                                    + "".join(f"<li>{v}</li>" for v in valid_values)
                                    + "</ul>"
                                )
                                error_str = msg[
                                    "invalid_column_value_with_list"
                                ].format(
                                    invalid_value=row,
                                    column_name=field["label"],
                                    row=i,
                                    valid_values=valid_values,
                                )
                                self.errors.append(error_str)
                                self.flag = False
                        elif type == "TEXT_FIELD":
                            regex = field.get("regex", "")
                            if regex:
                                lg.debug(
                                    "Regex: "
                                    + str(regex)
                                    + "| Row: "
                                    + str(row)
                                    + "| Column: "
                                    + column
                                )
                                if not re.match(regex, row):
                                    error_str = msg[
                                        "invalid_column_value_regex"
                                    ].format(
                                        invalid_value=row,
                                        column_name=field["label"],
                                        row=i,
                                        # expected_value=field.get("regex_description","") or f'<strong> {field.get("description","")} </strong>',
                                        field_description=field.get("description", ""),
                                        regex_pattern=regex,
                                    )
                                    self.errors.append(error_str)
                                    self.flag = False
                        elif type == "BIOSAMPLEACCESSION_FIELD":
                            if row not in biosampleAccessionsMap.keys():
                                # check biosample from ena
                                try:
                                    response = session.get(
                                        f"{ena_sample_service}/{row}", data={}
                                    )
                                    if response.status_code == requests.codes.ok:
                                        root = ET.fromstring(response.text)
                                        sample_name = root.find(".//SAMPLE_NAME")
                                        taxon_id = sample_name.find('TAXON_ID').text
                                        sample_accession = root.find(
                                            ".//SAMPLE"
                                        ).attrib['accession']
                                        if taxon_id:
                                            read_taxon_id = self.data.iloc[i - 2].get(
                                                "TAXON_ID", ""
                                            )
                                            if taxon_id != read_taxon_id:
                                                error_msg = msg[
                                                    "mismatched_value"
                                                ].format(
                                                    invalid_value=read_taxon_id,
                                                    column_name="TAXON_ID",
                                                    biosampleAccession=row,
                                                    row=i,
                                                )
                                                self.errors.append(error_msg)
                                                self.flag = False
                                            else:
                                                self.data[
                                                    f"{Validator.PREFIX_4_NEW_FIELD}sraAccession"
                                                ] = sample_accession
                                    else:
                                        error_msg = msg[
                                            "invalid_column_value_generic"
                                        ].format(
                                            invalid_value=row,
                                            column_name=field["label"],
                                            row=i,
                                            expected_value="a valid BioSample Accession",
                                        )

                                        self.errors.append(error_msg)
                                        self.flag = False
                                except Exception as e:
                                    lg.exception(e)
                                    error_msg = msg[
                                        "biosampleAccession_validation_exception"
                                    ].format(
                                        biosampleAccession=row,
                                        column_name=field["label"],
                                        row=i,
                                    )
                                    self.errors.append(error_msg)
                                    self.flag = False

                            else:
                                for (
                                    key,
                                    field,
                                ) in biosampleAccession_ext_field_map.items():
                                    value = self.data.iloc[i - 2].get(key, "")
                                    # specimen_id = self.data.iloc[i-2].get("SPECIMEN_ID","")
                                    # taxon_id = self.data.iloc[i-2].get("TAXON_ID","")
                                    sample = biosampleAccessionsMap.get(row)
                                    if key in sample and sample[key] != value:
                                        error_msg = msg["mismatched_value"].format(
                                            invalid_value=value,
                                            column_name=key,
                                            biosampleAccession=row,
                                            row=i,
                                        )
                                        self.errors.append(error_msg)
                                        self.flag = False

            else:
                self.errors.append(f"Invalid column <strong>{column}</strong>")
                self.flag = False
        return self.errors, self.warnings, self.flag, self.kwargs.get("isupdate")


class TaxonValidator(Validator):
    def validate(self):
        checklist = self.kwargs.get("checklist", {})
        taxid_column_name = f"{self.PREFIX_4_NEW_FIELD}taxon_id"
        scientific_name_column_name = f"{self.PREFIX_4_NEW_FIELD}scientific_name"
        for key, field in checklist["fields"].items():
            type = field.get("type", "")
            match type:
                case "TAXON_ID_FIELD":
                    taxon_id_set = set([x for x in self.data[key].tolist() if x])
                    # notify_frontend(data={"profile_id": self.profile_id},
                    #                msg="Querying NCBI for TAXON_IDs in manifest",
                    #                action="info",
                    #                html_id="sample_info")
                    taxon_id_list = list(taxon_id_set)
                    if any(x for x in taxon_id_list):
                        for taxon in taxon_id_list:
                            # Check if taxon ID is an integer
                            if not re.match('^[0-9]+$', taxon):
                                matching_rows = self.data.index[
                                    self.data[key] == taxon
                                ].tolist()

                                for row in matching_rows:
                                    self.errors.append(
                                        msg['invalid_column_value_generic'].format(
                                            invalid_value=taxon,
                                            column_name=field['label'],
                                            row=row + 2,
                                            expected_value='a whole number (integer) that is a valid NCBI taxon ID',
                                        )
                                    )
                                    self.flag = False
                                continue

                            # check if taxon is submittable
                            ena_taxon_errors, taxinfo = check_taxon_ena_submittable(
                                taxon, is_binomial_required=False, by="id"
                            )
                            if ena_taxon_errors:
                                self.errors += ena_taxon_errors
                                self.flag = False
                            else:
                                if not taxid_column_name in self.data.columns:
                                    self.data[taxid_column_name] = ""
                                self.data.loc[
                                    self.data[key] == taxon, taxid_column_name
                                ] = taxinfo["taxId"]
                                self.data.loc[
                                    self.data[key] == taxon, scientific_name_column_name
                                ] = taxinfo["scientificName"]

                case "SCIENTIFIC_NAME_FIELD":
                    scientific_name_set = set([x for x in self.data[key].tolist() if x])
                    # notify_frontend(data={"profile_id": self.profile_id},
                    #                msg="Querying NCBI for TAXON_IDs in manifest",
                    #                action="info",
                    #                html_id="sample_info")
                    scientific_name_list = list(scientific_name_set)
                    if any(x for x in scientific_name_list):
                        for scientific_name in scientific_name_list:
                            # Check if scientific name is a string
                            if not re.match(r'^[A-Za-z\s]+$', scientific_name):
                                matching_rows = self.data.index[
                                    self.data[key] == scientific_name
                                ].tolist()

                                for row in matching_rows:
                                    self.errors.append(
                                        msg['invalid_column_value_generic'].format(
                                            invalid_value=scientific_name,
                                            column_name=field['label'],
                                            row=row + 2,
                                            expected_value='a valid scientific name',
                                        )
                                    )
                                    self.flag = False
                                continue

                            # check if taxon is submittable
                            ena_taxon_errors, taxinfo = check_taxon_ena_submittable(
                                scientific_name,
                                is_binomial_required=False,
                                by="binomial",
                            )
                            if ena_taxon_errors:
                                self.errors += ena_taxon_errors
                                self.flag = False
                            else:
                                if not taxid_column_name in self.data.columns:
                                    self.data[taxid_column_name] = ""
                                self.data.loc[
                                    self.data[key] == scientific_name, taxid_column_name
                                ] = taxinfo["taxId"]
                                self.data.loc[
                                    self.data[key] == scientific_name,
                                    scientific_name_column_name,
                                ] = taxinfo["scientificName"]
        return self.errors, self.warnings, self.flag, self.kwargs.get("isupdate")


class OntologyValidator(Validator):
    def validate(self):
        checklist = self.kwargs.get("checklist", {})
        for key, field in checklist["fields"].items():
            type = field.get("type", "")
            if type == "ONTOLOGY":
                if key not in self.data.columns:
                    continue
                for row, value in self.data[key].items():
                    if value:
                        ontology = field.get("ontology", "").split(":")
                        if len(ontology) == 2:
                            try:
                                is_valid_term = check_ontology_term(
                                    ontology_id=ontology[0],
                                    ancestor=ontology[1],
                                    term=value,
                                )
                            except OntologyLookupUnavailable:
                                # Report it once and stop as every other lookup would
                                # also wait for OLS to time out
                                self.errors.append(
                                    msg["ontology_lookup_unavailable"].format(
                                        column_name=field["label"],
                                        ontology_name=field.get("ontology", ""),
                                    )
                                )
                                self.flag = False
                                return (
                                    self.errors,
                                    self.warnings,
                                    self.flag,
                                    self.kwargs.get("isupdate"),
                                )
                            if not is_valid_term:
                                error_msg = msg["invalid_column_value_ontology"].format(
                                    invalid_value=value,
                                    column_name=field["label"],
                                    row=row + 2,
                                    ontology_name=field.get("ontology", ""),
                                    ontology_link=field.get("ontology_link", ""),
                                )

                                self.errors.append(error_msg)
                                self.flag = False
                        else:
                            self.errors.append(
                                f"Ontology term reference is missing for column <strong>{field['label']}</strong>"
                            )
                            self.flag = False
        return self.errors, self.warnings, self.flag, self.kwargs.get("isupdate")
