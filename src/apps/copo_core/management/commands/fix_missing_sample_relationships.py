import re
import subprocess

from Bio import Entrez
from django.conf import settings
from django.core.management import BaseCommand

import common.dal.copo_da as da
from common.dal.mongo_util import cursor_to_list
from common.dal.sample_da import Sample
from common.utils.helpers import get_env
from src.apps.copo_core.management.commands import update_samplefield

# To run this file in the PyCharm terminal: $ python manage.py fix_missing_sample_relationships

# The class must be named Command, and subclass BaseCommand


class Command(BaseCommand):
    # Show this when the user types help
    help = "Fix missing relationships between sample specimens"
    Entrez.email = settings.PROJECT_SUPPORT_EMAIL

    def get_sample_relationship(self, sample):
        organism_part = sample['ORGANISM_PART']
        species_list = sample['species_list'][0]

        if species_list["SYMBIONT"] == "SYMBIONT":
            biosample_relationship_field = "sampleSymbiontOf"
        elif species_list["SYMBIONT"] == "TARGET" and organism_part != "WHOLE_ORGANISM":
            biosample_relationship_field = "sampleDerivedFrom"
        else:
            # If the value of the field, "ORGANISM_PART", is equal to "WHOLE_ORGANISM"
            biosample_relationship_field = "sampleSameAs"

        return biosample_relationship_field

    def retrieve_accession_from_ena(self, sraAccession):
        # Retrieve the accession also known as biosample accession from the ENA webin submission portal
        # Look at the xml format in the DTOLSubmission class to see how to retrieve a value of a tag for the accession
        # Use the links sent to determine how to search for the biosample from the ENA website
        ena_api_search_service = get_env('ENA_PORTAL_SEARCH_URL')
        curl_cmd = r"""curl -X POST -H "Content-Type: application/x-www-form-urlencoded" -d 'result=sample&query=secondary_sample_accession={}&fields=accession&format=json' {}""".format(
            sraAccession, ena_api_search_service
        )

        try:
            source_submitted_on_ENA = subprocess.check_output(curl_cmd, shell=True)
            decodedOutput = source_submitted_on_ENA.decode(
                'utf-8'
            )  # Convert bytes to string
            pattern_accession = "SAMEA\d{9}"
            # Checks if pattern matches and the field exists to prevent an AttributeError: 'NoneType' error
            # isPatternAMatch = re.search(pattern_accession, decodedOutput)
            # if isPatternAMatch:
            accession_value = re.search(pattern_accession, decodedOutput).group(0)
            return accession_value
        except subprocess.CalledProcessError as error:
            print("Ping stdout output: ", error.output)

    def update_sample_relationship(self, command, sample, source_object):
        # Update the relationship of the sample
        biosample_relationship_field = self.get_sample_relationship(sample)

        # Insert the missing relationship of the biosample by calling the "update_samplefield.py" script
        relationship_value = source_object[0]["biosampleAccession"]
        update_relationship_command = f"{sample['biosampleAccession']}:{biosample_relationship_field}:{relationship_value} "

        command.handle(samples=update_relationship_command)

    # A command must define handle()
    def handle(self, *args, **options):
        # Find the list of biosamples that have no relationship
        samples_in_db = cursor_to_list(
            Sample()
            .get_collection_handle()
            .find(
                {
                    "status": "accepted",
                    "tol_project": {"$in": ["DTOL", "ASG"]},
                    "sampleDerivedFrom": {"$exists": False},
                    "sampleSameAs": {"$exists": False},
                    "sampleSymbiontOf": {"$exists": False},
                    "biosampleAccession": {"$ne": ""},
                }
            )
        )

        # Get all the biosamples to be updated based on the value of the field, "biosampleAccession"
        # updates_to_make = [x['biosampleAccession'] for x in samples_in_db]
        # print("biosampleAccession: ", updates_to_make)

        # Check if the source of a biosample has an accession already
        for sample in samples_in_db:
            specimen_id = sample['SPECIMEN_ID']
            # Get source object based on the field, "specimen_ID"
            source_object = da.Source().get_by_specimen(specimen_id)
            # Sources should only result in one object
            assert len(source_object) == 1
            # Instantiate the Command() before using it
            command = update_samplefield.Command()

            # Check if "biosampleAccession" field and "sraAccession" field exist in the source object
            # .get(<field-name>,"") prevents a KeyError if a field does not exist
            if source_object[0].get("biosampleAccession", "") and source_object[0].get(
                "sraAccession", ""
            ):
                print("\"biosampleAccession\" and \"sraAccession\" fields exist")
                self.update_sample_relationship(command, sample, source_object)
            else:
                print(
                    "\"biosampleAccession\" field and \"sraAccession\" field do not exist but an error exists"
                )

                """Access the ENA production webin submission portal to get the values of 
                   the"biosampleAccession" field and the "accession" """

                error_to_parse = source_object[0].get("error", "")
                if (
                    "The object being added already exists in the submission account with accession"
                    in error_to_parse
                ):
                    # Catch alias and accession
                    pattern_accession = "ERS\d{7}"
                    sraAccession = re.search(pattern_accession, error_to_parse).group()

                    accession = self.retrieve_accession_from_ena(sraAccession)

                    """ Update the "SourceCollection" with values for the fields:
                     "biosampleAccession", "sraAccession", "submissionAccession" and "error1" """

                    """ The value of the "submissionAccession" field is lost so the value, "ERA000000",
                        is entered as the default value in order for it to be consistent with an
                        actual value for the "submissionAccession" """

                    da.Source().update_field(
                        "biosampleAccession", accession, source_object[0]["_id"]
                    )
                    da.Source().update_field(
                        "sraAccession", sraAccession, source_object[0]["_id"]
                    )
                    da.Source().update_field(
                        "submissionAccession", "ERA000000", source_object[0]["_id"]
                    )
                    da.Source().update_field(
                        "error1",
                        "Wrong submission accession entered manually for db consistency",
                        source_object[0]["_id"],
                    )

                    self.update_sample_relationship(command, sample, source_object)

                    """ Insert a note/comment field in the "SourcesCollection" and "SampleCollection" 
                        as a record to convey that the sample was updated with the script 
                    """
                    da.Source().update_field(
                        "copo_admin_note",
                        "Source was updated with the script, "
                        "\"fix_missing_sample_relationships.py\"",
                        source_object[0]["_id"],
                    )

                    da.Sample().update_field(
                        "copo_admin_note",
                        "Sample was updated with the script, "
                        "\"fix_missing_sample_relationships.py\"",
                        sample["_id"],
                    )
                else:
                    # If "error" field does not exist or the error is in a different format than expected
                    print(
                        '\n****************************************************************************************'
                    )
                    print(
                        '****************************************************************************************\n'
                    )
                    print(
                        f"Look at the sample with biosampleAccession, {sample['biosampleAccession']}, to determine "
                        f"what the error could be."
                    )
                    print(
                        '\n****************************************************************************************'
                    )
                    print(
                        '****************************************************************************************'
                    )
