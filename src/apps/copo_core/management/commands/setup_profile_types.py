from typing import Any

from django.core.management.base import BaseCommand
from django.db import transaction
from django.db.models import Q

from common.dal.copo_base_da import DataSchemas
from src.apps.copo_core.models import (
    AssociatedProfileType,
    Component,
    ProfileType,
    RecordActionButton,
    TitleButton,
)

from .profile_components_description import COMPONENTS_DESCRIPTION
from .profile_components_tour_config import COMPONENTS_TOUR_CONFIG

'''
*** ProfileType ***

 id | type     | description                                                                                          | widget_colour | is_dtol_profile | is_permission_required | is_sample_released_on_submission | is_deprecated | pre_save_action                                                 | post_save_action                                                 | post_delete_action                                      | tour_id
----+----------+------------------------------------------------------------------------------------------------------+---------------+-----------------+------------------------+----------------------------------+---------------+-----------------------------------------------------------------+------------------------------------------------------------------+---------------------------------------------------------+-------------------------------
  1 | asg      | Aquatic Symbiosis Genomics (ASG) — sequencing genomes of aquatic symbiotic organisms                 | #8060d0       | t               | t                      | f                                | f             |                                                                 | src.apps.copo_profile.utils.profile_utils.post_save_dtol_profile |                                                         | profile_title publish_profile
  2 | biodata  | Biodata — general-purpose profiles for biological data submissions                                   | #5cbce8       | f               | f                      | f                                | f             |                                                                 |                                                                  |                                                         | profile_title
  3 | dtol     | Darwin Tree of Life (DTOL) — sequencing all eukaryotic species in Britain and Ireland                | #4cc86c       | t               | t                      | f                                | f             |                                                                 | src.apps.copo_profile.utils.profile_utils.post_save_dtol_profile |                                                         | profile_title publish_profile
  4 | dtolenv  | Darwin Tree of Life Environmental Samples (DTOLENV) — environmental and metagenomic samples for DToL | #f0a44a       | t               | t                      | f                                | f             |                                                                 |                                                                  |                                                         | profile_title publish_profile
  5 | ei_edp   | Earlham Data Portal (EDP)                                                                            | #FF0000       | f               | t                      | t                                | f             | src.apps.ei_edp.utils.edp_utils.pre_save_edp_profile            | src.apps.ei_edp.utils.edp_utils.post_save_edp_profile            | src.apps.ei_edp.utils.edp_utils.post_delete_edp_profile | profile_title
  6 | erga     | European Reference Genome Atlas (ERGA) — generating reference genomes for European biodiversity      | #e25098       | t               | t                      | f                                | f             | src.apps.copo_profile.utils.profile_utils.pre_save_erga_profile | src.apps.copo_profile.utils.profile_utils.post_save_dtol_profile |                                                         | profile_title publish_profile
  7 | genomics | Genomics — standalone genomics profiles for general submissions                                      | #4db8a8       | f               | f                      | f                                | t             |                                                                 |                                                                  |                                                         |
'''

"""
*** Component ***

 id | name              | title                   | button_label    | widget_icon    | widget_colour | widget_icon_class    | material_icon | table_id                | reverse_url                                        | subtitle            | base_component    | schema_name         | upload_folder | show_count
----+-------------------+-------------------------+-----------------+----------------+---------------+----------------------+---------------+-------------------------+----------------------------------------------------+---------------------+-------------------+---------------------+---------------+------------
  1 | accessions        | Accessions              | Accessions      | database       | pink          | fa fa-database       | storage       | accessions_table        | copo_accession:copo_accessions                     |                     | accessions        |                     |               | f
  2 | accessions_schema | Accessions              | Accessions      | database       | pink          | fa fa-database       | storage       | accessions_schema_table | copo_accessions_schema:copo_accessions_schema      | #component_subtitle | accessions_schema |                     |               | f
  3 | assembly          | Assemblies              | Assemblies      | puzzle piece   | violet        | fa fa-layer-group    | layers        | assembly_table          | copo_assembly_submission:copo_assembly             |                     | assembly          |                     |               | t
  4 | files             | Data files              | Data files      | file           | blue          | fa fa-folder-open    | folder_open   | files_table             | copo_file:copo_files                               |                     | files             |                     |               | t
  5 | general_sample    | Samples                 | Samples         | lab            | olive         | fa fa-vial           | labs          | sample_table            | copo_sample:copo_general_samples                   | #component_subtitle | general_sample    |                     |               | t
  6 | lims_integration  | LIMS integration        | LIMS            | clipboard list | grey          | fa fa-clipboard-list | lab_profile   | schema_records_table    | copo_schema_submission:copo_schema_component       | #component_subtitle | schema_records    | EI_EDP              | lims          | t
  7 | profile           | Work profiles           | Work profiles   |                |               |                      |               | copo_profiles_table     |                                                    | #component_subtitle | profile           |                     |               | f
  8 | read              | Reads                   | Reads           | dna            | orange        | fa fa-microscope     | genetics      | read_table              | copo_read_submission:copo_reads                    | #component_subtitle | read              |                     |               | t
  9 | reads_schema      | Reads                   | Reads           | dna            | orange        | fa fa-microscope     | genetics      | schema_records_table    | copo_schema_submission:copo_schema_component       | #component_subtitle | schema_records    | COPO_READ           | read          | t
 10 | rembi             | Images                  | Images          | image          | teal          | fa fa-images         | photo_library | schema_records_table    | copo_schema_submission:copo_schema_component       | #component_subtitle | schema_records    | COPO_IMAGE_REMBI    | images        | t
 11 | sample            | Samples                 | Samples         | lab            | olive         | fa fa-vial           | labs          | sample_table            | copo_sample:copo_samples                           |                     | sample            |                     |               | t
 12 | seqannotation     | Annotations             | Annotations     | tag            | yellow        | fa fa-file-lines     | edit_note     | seqannotation_table     | copo_seq_annotation_submission:copo_seq_annotation |                     | seqannotation     |                     |               | t
 13 | singlecell        | Single-cell             | Single-cell     | microscope     | green         | fa fa-microscope     | microbiology  | schema_records_table    | copo_schema_submission:copo_schema_component       | #component_subtitle | schema_records    | COPO_SINGLE_CELL    | singlecell    | t
 14 | stx_fish          | Spatial Transcriptomics | Spatial (image) | image          | violet        | fa fa-flask          | biotech       | schema_records_table    | copo_schema_submission:copo_schema_component       | #component_subtitle | schema_records    | COPO_IMAGE_STX_FISH | images        | t
 15 | taggedseq         | Barcoding manifests     | Barcoding       | barcode        | red           | fa fa-barcode        | barcode       | tagged_seq_table        | copo_barcoding_submission:copo_taggedseq           | #component_subtitle | taggedseq         |                     |               | t
"""

"""
*** RecordActionButton ***

 id | name                                    | title                                                          | label                 | type   | error_message                                                                         | icon_class          | action                           | icon_colour | tour_id
----+-----------------------------------------+----------------------------------------------------------------+-----------------------+--------+---------------------------------------------------------------------------------------+---------------------+----------------------------------+-------------+-------------------------------------------------------
  1 | add_local_all                           | Add file by browsing local file system                         | Add                   |        | Add file by browsing local file system                                                | fa fa-desktop       | add_files_locally                | blue        | add_file_record_button_local
  2 | add_record_all                          | Add record                                                     | Add                   |        |                                                                                       | fa fa-plus-circle   | add                              | blue        | add_record_button
  3 | add_terminal_all                        | Add file by terminal                                           | Add                   |        |                                                                                       | fa fa-terminal      | add_files_by_terminal            | blue        | add_file_record_button_terminal
  4 | delete_read_multi                       | Delete records                                                 | Delete                | multi  | Please select one or more records to delete                                           | fa fa-trash-can     | delete_read                      | red         | delete_record_button
  5 | delete_record_multi                     | Delete records                                                 | Delete                | multi  | Please select one or more records to delete                                           | fa fa-trash-can     | validate_and_delete              | red         | delete_record_button
  6 | delete_sample_multi                     | Delete records                                                 | Delete                | multi  | Please select one or more records to delete                                           | fa fa-trash-can     | delete_sample                    | red         | delete_record_button
  7 | delete_schema_multi                     | Delete records                                                 | Delete                | multi  | Please select one or more records to delete                                           | fa fa-trash-can     | delete_schema_records            | red         | delete_record_button
  8 | download_general_sample_manifest_single | Download manifest                                              | Download manifest     | single | Please select one of samples in the manifest to download                              | fa fa-download      | download-sample-manifest         | blue        | download_manifest_record_button
  9 | download_permits_multiple               | Download permits                                               | Download permits      | multi  | Please select one or more sample records from the table shown to download permits for | fa fa-download      | download-permits                 | orange      | download_permits_record_button
 10 | download_sample_manifest_single         | Download manifest                                              | Download manifest     | single | Please select one of samples in the manifest to download                              | fa fa-download      | download-sample-manifest         | blue        | download_manifest_record_button
 11 | download_schema_manifest_single         | Download manifest                                              | Download manifest     | single | Please select one of studies in the manifest to download                              | fa fa-download      | download-schema-records-manifest | blue        | download_manifest_record_button
 12 | download_tagged_seq_single              | Download manifest                                              | Download manifest     | single | Please select one of tagged sequences (or barcoding data) in the table to download    | fa fa-download      | download-tagged-seq-manifest     | blue        | download_manifest_record_button
 13 | edit_record_single                      | Edit record                                                    | Edit                  | single | Please select a record to edit                                                        | fa fa-pencil-square | edit                             | green       | edit_record_button
 14 | link_existing_samples                   | Link existing samples                                          | Link existing samples | single |                                                                                       | fa fa-link          | link_existing_samples            | teal        | link_existing_samples_record_button
 15 | make_snapshot                           | Make snapshot                                                  | Make snapshot         | single | Please select one record to make snapshot                                             | fa fa-camera-retro  | make_snapshot                    | grey        | make_snapshot_record_button
 16 | publish_schema_records_single_ena       | Publish record to ENA                                          | Publish to ENA        | single | Please select one record to publish                                                   | fa fa-globe         | publish_schema_records_ena       | teal        | publish_record_button publish_study
 17 | publish_schema_records_single_zenodo    | Publish record to Zenodo                                       | Publish to Zenodo     | single | Please select one record to publish                                                   | fa fa-globe         | publish_schema_records_zenodo    | blue        | publish_record_button_zenodo
 18 | register_samples                        | Register samples                                               | Register samples      | single |                                                                                       | fa fa-vials         | register_samples                 | teal        | register_samples_record_button
 19 | releasestudy                            | Publish study                                                  | Publish study         | single |                                                                                       | fa fa-globe         | release_study                    | blue        | publish_record_button
 20 | submit_annotation_multi                 | Submit annotation                                              | Submit                | multi  | Please select one or more record to submit                                            | fa fa-paper-plane   | submit_annotation                | teal        | submit_record_button
 21 | submit_assembly_multi                   | Submit assembly                                                | Submit                | multi  | Please select one or more record to submit                                            | fa fa-paper-plane   | submit_assembly                  | teal        | submit_record_button
 22 | submit_general_sample_multi             | Submit sample to ENA                                           | Submit to ENA         | multi  | Please select one or more record to submit                                            | fa fa-paper-plane   | submit_sample                    | teal        | submit_record_button submit_general_sample_ena_button
 23 | submit_read_multi                       | Submit read                                                    | Submit                | multi  | Please select one or more record to submit                                            | fa fa-paper-plane   | submit_read                      | teal        | submit_record_button
 24 | submit_schema_records_single_ena        | Submit a record along with its associated data files to ENA    | Submit to ENA         | single | Please select one record to submit                                                    | fa fa-paper-plane   | submit_schema_records_ena        | teal        | submit_record_button
 25 | submit_schema_records_single_sapio      | Submit record to Sapio                                         | Submit to Sapio       | single | Please select one record to submit                                                    | fa fa-paper-plane   | submit_lims_sapio                | teal        | submit_record_button_sapio
 26 | submit_schema_records_single_zenodo     | Submit a record along with its associated data files to Zenodo | Submit to Zenodo      | single | Please select one record to submit                                                    | fa fa-paper-plane   | submit_schema_records_zenodo     | blue        | submit_record_button_zenodo
 27 | submit_tagged_seq_multi                 | Submit Tagged sequence                                         | Submit                | multi  | Please select one or more record to submit                                            | fa fa-paper-plane   | submit_tagged_seq                | teal        | submit_record_button
 28 | view_images_multiple                    | View images                                                    | View images           | multi  | Please select one or more sample records from the table shown to view images for      | fa fa-eye           | view-images                      | teal        | view_images_record_button
"""

"""
*** TitleButton ***

 id | name                                    | template                                                                                                                                                                                                                                                                               | additional_attr
----+-----------------------------------------+----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------+--------------------------
  1 | accept_reject_samples                   | <button style="display: none" title="Accept or reject Tree of Life samples"             class="big circular ui icon teal button accept_reject_samples copo-tooltip" data-tour-id="accept_reject_samples_title_button">         <i class="icon tasks sign"></i>     </button>           |
  2 | copo_accessions                         | <button style="display: none" title="View accessions dashboard"             class="big circular ui icon pink button copo_accessions copo-tooltip" data-tour-id="accession_dashboard_title_button">         <i class="icon sitemap"></i>     </button>                                  |
  3 | download_blank_manifest_template        | <a  title="Download manifest template"             class="big circular ui icon brown button download-blank-manifest-template copo-tooltip" target="_blank" data-tour-id="download_blank_manifest_title_button">         <i class="icon download sign"></i>     </a>                    | href:#blank_manifest_url
  4 | download_sop                            | <a title="Download Standard Operating Procedure (SOP)"         class="big circular ui icon yellow button download-sop copo-tooltip" target="_blank" data-tour-id="download_sop_title_button">         <i class="icon download sign"></i>     </a>                                      | href:#sop_url
  5 | new_component_template                  | <button title="Add record"             class="big circular ui icon primary button new-component-template copo-tooltip" data-tour-id="new_component_title_button">         <i class="icon add sign"></i>     </button>                                                                  |
  6 | new_general_sample_spreadsheet_template | <button style="display: inline" title="Add or update samples from spreadsheet"             class="big circular ui icon button new-general-sample-spreadsheet-template copo-tooltip" data-tour-id="new_spreadsheet_title_button">         <i class="icon table sign"></i>     </button> |
  7 | new_local_file                          | <button title="Add file by browsing local file system"             class="big circular ui icon primary button new-local-file copo-tooltip" data-tour-id="new_file_button_local">         <i class="icon desktop sign"></i>     </button>                                               |
  8 | new_reads_spreadsheet_template          | <button style="display: inline" title="Add reads from spreadsheet"             class="big circular ui icon button new-reads-spreadsheet-template copo-tooltip" data-tour-id="new_spreadsheet_title_button">         <i class="icon table sign"></i>     </button>                      |
  9 | new_samples_spreadsheet_template        | <button   title="Add or update samples from spreadsheet"             class="big circular ui icon button new-samples-spreadsheet-template copo-tooltip" data-tour-id="new_samples_button">         <i class="icon table sign"></i>     </button>                                        |
 10 | new_schema_spreadsheet_template         | <button style="display: inline" title="Add study from spreadsheet"             class="big circular ui icon button new-schema-records-spreadsheet-template copo-tooltip" data-tour-id="new_spreadsheet_title_button">         <i class="icon table sign"></i>     </button>             |
 11 | new_taggedseq_spreadsheet_template      | <button style="display: inline" title="Add tagged sequences from spreadsheet"             class="big circular ui icon button new-taggedseq-spreadsheet-template copo-tooltip" data-tour-id="new_spreadsheet_title_button">         <i class="icon table sign"></i>     </button>       |
 12 | new_terminal_file                       | <button title="Add file by terminal"             class="big circular ui icon primary button new-terminal-file copo-tooltip"  data-tour-id="new_file_button_terminal">         <i class="icon terminal sign"></i>     </button>                                                         |
 13 | quick_tour_template                     | <button title="Take a tour of this page"             class="big circular ui icon orange button start-tour quick-tour-template copo-tooltip" data-tour-id="quick_tour_title_button">         <i class="icon lightbulb"></i>     </button>                                               |
 14 | tol_inspect                             | <button style="display: none" title="Inspect Tree of Life data"             class="big circular ui icon yellow button tol_inspect copo-tooltip" data-tour-id="tol_inspect_title_button">         <i class="icon clipboard list"></i>     </button>                                     |
 15 | tol_inspect_gal                         | <button class="big circular ui icon green button tol_inspect_gal copo-tooltip" title="Inspect Tree of Life data by Genome Acquisition Labs" data-tour-id="tol_inspect_gal_title_button">         <i class="icon building"></i>     </button>                                           |
"""


# The class must be named Command, and subclass BaseCommand
class Command(BaseCommand):
    # Show this when the user types help
    help = "Add profile type definition to the database"

    def __init__(self):
        super().__init__()

    def _set_component_tour_config(self):
        '''
        Assign or update the quick tour configuration of each component listed
        in `COMPONENTS_TOUR_CONFIG` in `profile_components_tour_config.py`.

        A component that does not exist is skipped with a warning and the
        remaining configs are applied.
        '''
        count = 0
        for component_name, config in COMPONENTS_TOUR_CONFIG.items():
            updated = Component.objects.filter(name=component_name).update(
                tour_config=config
            )
            if updated:
                count += 1
            else:
                self.stdout.write(
                    self.style.WARNING(
                        f"Component '{component_name}' not found. Skipping tour config load."
                    )
                )

        self.stdout.write(
            self.style.SUCCESS(f'Added {count} tour configs to components\n\n')
        )

    def _set_component_descriptions(self):
        # Assign or update the description shown on a component's page
        # by loading it from the `profile_components_description.py` file
        count = 0
        for component_name, description in COMPONENTS_DESCRIPTION.items():
            updated = Component.objects.filter(name=component_name).update(
                description=description
            )
            if updated:
                count += 1
            else:
                self.stdout.write(
                    self.style.WARNING(
                        f"Component '{component_name}' not found. Skipping description load."
                    )
                )

        self.stdout.write(
            self.style.SUCCESS(f'Added {count} descriptions to components\n\n')
        )

    # Roll back if any step fails so that the existing records are not left deleted
    @transaction.atomic
    def handle(self, *args, **options):
        self.stdout.write("Removing Record Action Button ")
        RecordActionButton().remove_all_record_action_buttons()
        self.stdout.write("Adding Record Action Button ")

        add_local_all = RecordActionButton().create_record_action_button(
            name="add_local_all",
            title="Add file by browsing local file system",
            label="Add",
            type="",
            error_message="Add file by browsing local file system",
            icon_class="fa fa-desktop",
            action="add_files_locally",
            icon_colour="blue",
            tour_id="add_file_record_button_local",
        )

        add_terminal_all = RecordActionButton().create_record_action_button(
            name="add_terminal_all",
            title="Add file by terminal",
            label="Add",
            type="",
            error_message="",
            icon_class="fa fa-terminal",
            action="add_files_by_terminal",
            icon_colour="blue",
            tour_id="add_file_record_button_terminal",
        )

        add_record_all = RecordActionButton().create_record_action_button(
            name="add_record_all",
            title="Add record",
            label="Add",
            type="",
            error_message="",
            icon_class="fa fa-plus-circle",
            action="add",
            icon_colour="blue",
            tour_id="add_record_button",
        )

        edit_record_single = RecordActionButton().create_record_action_button(
            name="edit_record_single",
            title="Edit record",
            label="Edit",
            type="single",
            error_message="Please select a record to edit",
            icon_class="fa fa-pencil-square",
            action="edit",
            icon_colour="green",
            tour_id="edit_record_button",
        )

        # Samples are registered in batches under EDP profiles. The button's
        # label changes to 'Add more samples' once a EDP profile has a
        # sample batch
        register_samples = RecordActionButton().create_record_action_button(
            name="register_samples",
            title="Register samples",
            label="Register samples",
            type="single",
            error_message="",
            icon_class="fa fa-vials",
            action="register_samples",
            icon_colour="teal",
            tour_id="register_samples_record_button",
        )

        link_existing_samples = RecordActionButton().create_record_action_button(
            name="link_existing_samples",
            title="Link existing samples",
            label="Link existing samples",
            type="single",
            error_message="",
            icon_class="fa fa-link",
            action="link_existing_samples",
            icon_colour="teal",
            tour_id="link_existing_samples_record_button",
        )

        releasestudy = RecordActionButton().create_record_action_button(
            name="releasestudy",
            title="Publish study",
            label="Publish study",
            type="single",
            error_message="",
            icon_class="fa fa-globe",
            action="release_study",
            icon_colour="blue",
            tour_id="publish_record_button",
        )

        publish_schema_records_single_ena = (
            RecordActionButton().create_record_action_button(
                name="publish_schema_records_single_ena",
                title="Publish record to ENA",
                label="Publish to ENA",
                type="single",
                error_message="Please select one record to publish",
                icon_class="fa fa-globe",
                action="publish_schema_records_ena",
                icon_colour="teal",
                tour_id="publish_record_button publish_study",
            )
        )

        publish_schema_records_single_zenodo = (
            RecordActionButton().create_record_action_button(
                name="publish_schema_records_single_zenodo",
                title="Publish record to Zenodo",
                label="Publish to Zenodo",
                type="single",
                error_message="Please select one record to publish",
                icon_class="fa fa-globe",
                action="publish_schema_records_zenodo",
                icon_colour="blue",
                tour_id="publish_record_button_zenodo",
            )
        )

        make_snapshot = RecordActionButton().create_record_action_button(
            name="make_snapshot",
            title="Make snapshot",
            label="Make snapshot",
            type="single",
            error_message="Please select one record to make snapshot",
            icon_class="fa fa-camera-retro",
            action="make_snapshot",
            icon_colour="grey",
            tour_id="make_snapshot_record_button",
        )

        view_images_multiple = RecordActionButton().create_record_action_button(
            name="view_images_multiple",
            title="View images",
            label="View images",
            type="multi",
            error_message="Please select one or more sample records from the table shown to view images for",
            icon_class="fa fa-eye",
            action="view-images",
            icon_colour="teal",
            tour_id="view_images_record_button",
        )
        submit_schema_records_single_sapio = (
            RecordActionButton().create_record_action_button(
                name="submit_schema_records_single_sapio",
                title="Submit record to Sapio ",
                label="Submit to Sapio",
                type="single",
                error_message="Please select one record to submit",
                icon_class="fa fa-paper-plane",
                action="submit_lims_sapio",
                icon_colour="teal",
                tour_id="submit_record_button_sapio",
            )
        )
        download_permits_multiple = RecordActionButton().create_record_action_button(
            name="download_permits_multiple",
            title="Download permits",
            label="Download permits",
            type="multi",
            error_message="Please select one or more sample records from the table shown to download permits for",
            icon_class="fa fa-download",
            action="download-permits",
            icon_colour="orange",
            tour_id="download_permits_record_button",
        )

        download_general_sample_manifest_single = RecordActionButton().create_record_action_button(
            name="download_general_sample_manifest_single",
            title="Download manifest",
            label="Download manifest",
            type="single",
            error_message="Please select one of samples in the manifest to download",
            icon_class="fa fa-download",
            action="download-sample-manifest",
            icon_colour="blue",
            tour_id="download_manifest_record_button",
        )

        download_sample_manifest_single = RecordActionButton().create_record_action_button(
            name="download_sample_manifest_single",
            title="Download manifest",
            label="Download manifest",
            type="single",
            error_message="Please select one of samples in the manifest to download",
            icon_class="fa fa-download",
            action="download-sample-manifest",
            icon_colour="blue",
            tour_id="download_manifest_record_button",
        )

        download_tagged_seq_manifest_single = RecordActionButton().create_record_action_button(
            name="download_tagged_seq_single",
            title="Download manifest",
            label="Download manifest",
            type="single",
            error_message="Please select one of tagged sequences (or barcoding data) in the table to download",
            icon_class="fa fa-download",
            action="download-tagged-seq-manifest",
            icon_colour="blue",
            tour_id="download_manifest_record_button",
        )

        download_schema_manifest_single = RecordActionButton().create_record_action_button(
            name="download_schema_manifest_single",
            title="Download manifest",
            label="Download manifest",
            type="single",
            error_message="Please select one of studies in the manifest to download",
            icon_class="fa fa-download",
            action="download-schema-records-manifest",
            icon_colour="blue",
            tour_id="download_manifest_record_button",
        )

        delete_sample_multi = RecordActionButton().create_record_action_button(
            name="delete_sample_multi",
            title="Delete records",
            label="Delete",
            type="multi",
            error_message="Please select one or more records to delete",
            icon_class="fa fa-trash-can",
            action="delete_sample",
            icon_colour="red",
            tour_id="delete_record_button",
        )

        delete_record_multi = RecordActionButton().create_record_action_button(
            name="delete_record_multi",
            title="Delete records",
            label="Delete",
            type="multi",
            error_message="Please select one or more records to delete",
            icon_class="fa fa-trash-can",
            action="validate_and_delete",
            icon_colour="red",
            tour_id="delete_record_button",
        )

        delete_read_multi = RecordActionButton().create_record_action_button(
            name="delete_read_multi",
            title="Delete records",
            label="Delete",
            type="multi",
            error_message="Please select one or more records to delete",
            icon_class="fa fa-trash-can",
            action="delete_read",
            icon_colour="red",
            tour_id="delete_record_button",
        )

        delete_schema_multi = RecordActionButton().create_record_action_button(
            name="delete_schema_multi",
            title="Delete records",
            label="Delete",
            type="multi",
            error_message="Please select one or more records to delete",
            icon_class="fa fa-trash-can",
            action="delete_schema_records",
            icon_colour="red",
            tour_id="delete_record_button",
        )

        submit_tagged_seq_multi = RecordActionButton().create_record_action_button(
            name="submit_tagged_seq_multi",
            title="Submit Tagged sequence",
            label="Submit",
            type="multi",
            error_message="Please select one or more record to submit",
            icon_class="fa fa-paper-plane",
            action="submit_tagged_seq",
            icon_colour="teal",
            tour_id="submit_record_button",
        )

        submit_read_multi = RecordActionButton().create_record_action_button(
            name="submit_read_multi",
            title="Submit read",
            label="Submit",
            type="multi",
            error_message="Please select one or more record to submit",
            icon_class="fa fa-paper-plane",
            action="submit_read",
            icon_colour="teal",
            tour_id="submit_record_button",
        )

        submit_annotation_multi = RecordActionButton().create_record_action_button(
            name="submit_annotation_multi",
            title="Submit annotation",
            label="Submit",
            type="multi",
            error_message="Please select one or more record to submit",
            icon_class="fa fa-paper-plane",
            action="submit_annotation",
            icon_colour="teal",
            tour_id="submit_record_button",
        )

        submit_assembly_multi = RecordActionButton().create_record_action_button(
            name="submit_assembly_multi",
            title="Submit assembly",
            label="Submit",
            type="multi",
            error_message="Please select one or more record to submit",
            icon_class="fa fa-paper-plane",
            action="submit_assembly",
            icon_colour="teal",
            tour_id="submit_record_button",
        )

        submit_sample_multi = RecordActionButton().create_record_action_button(
            name="submit_general_sample_multi",
            title="Submit sample to ENA",
            label="Submit to ENA",
            type="multi",
            error_message="Please select one or more record to submit",
            icon_class="fa fa-paper-plane",
            action="submit_sample",
            icon_colour="teal",
            tour_id="submit_record_button submit_general_sample_ena_button",
        )

        submit_schema_records_single_ena = (
            RecordActionButton().create_record_action_button(
                name="submit_schema_records_single_ena",
                title="Submit a record along with its associated data files to ENA",
                label="Submit to ENA",
                type="single",
                error_message="Please select one record to submit",
                icon_class="fa fa-paper-plane",
                action="submit_schema_records_ena",
                icon_colour="teal",
                tour_id="submit_record_button",
            )
        )

        submit_schema_records_single_zenodo = (
            RecordActionButton().create_record_action_button(
                name="submit_schema_records_single_zenodo",
                title="Submit a record along with its associated data files to Zenodo",
                label="Submit to Zenodo",
                type="single",
                error_message="Please select one record to submit",
                icon_class="fa fa-paper-plane",
                action="submit_schema_records_zenodo",
                icon_colour="blue",
                tour_id="submit_record_button_zenodo",
            )
        )

        self.stdout.write("Record Action Button Added")
        records = RecordActionButton.objects.all()

        for record in records:
            self.stdout.write(record.name)

        self.stdout.write("Removing Title Button ")
        TitleButton().remove_all_title_buttons()
        self.stdout.write("Adding Title Button ")

        accept_reject_samples = TitleButton().create_title_button(
            name="accept_reject_samples",
            template="<button style=\"display: none\" title=\"Accept or reject Tree of Life samples\"             class=\"big circular ui icon teal button accept_reject_samples copo-tooltip\" data-tour-id=\"accept_reject_samples_title_button\">         <i class=\"icon tasks sign\"></i>     </button>",
            additional_attr="",
        )
        copo_accessions = TitleButton().create_title_button(
            name="copo_accessions",
            template="<button style=\"display: none\" title=\"View accessions dashboard\"             class=\"big circular ui icon pink button copo_accessions copo-tooltip\" data-tour-id=\"accession_dashboard_title_button\">         <i class=\"icon sitemap\"></i>     </button>",
            additional_attr="",
        )
        tol_inspect = TitleButton().create_title_button(
            name="tol_inspect",
            template="<button style=\"display: none\" title=\"Inspect Tree of Life data\"             class=\"big circular ui icon yellow button tol_inspect copo-tooltip\" data-tour-id=\"tol_inspect_title_button\">         <i class=\"icon clipboard list\"></i>     </button>",
            additional_attr="",
        )
        tol_inspect_gal = TitleButton().create_title_button(
            name="tol_inspect_gal",
            template="<button class=\"big circular ui icon green button tol_inspect_gal copo-tooltip\" title=\"Inspect Tree of Life data by Genome Acquisition Labs\" data-tour-id=\"tol_inspect_gal_title_button\">         <i class=\"icon building\"></i>     </button>",
            additional_attr="",
        )
        download_blank_manifest_template = TitleButton().create_title_button(
            name="download_blank_manifest_template",
            template="<a  title=\"Download manifest template\"             class=\"big circular ui icon brown button download-blank-manifest-template copo-tooltip\" target=\"_blank\" data-tour-id=\"download_blank_manifest_title_button\">         <i class=\"icon download sign\"></i>     </a>",
            additional_attr="href:#blank_manifest_url",
        )
        download_sop = TitleButton().create_title_button(
            name="download_sop",
            template="<a title=\"Download Standard Operating Procedure (SOP)\"         class=\"big circular ui icon yellow button download-sop copo-tooltip\" target=\"_blank\" data-tour-id=\"download_sop_title_button\">         <i class=\"icon download sign\"></i>     </a>",
            additional_attr="href:#sop_url",
        )
        new_taggedseq_spreadsheet_template = TitleButton().create_title_button(
            name="new_taggedseq_spreadsheet_template",
            template="<button style=\"display: inline\" title=\"Add tagged sequences from spreadsheet\"             class=\"big circular ui icon button new-taggedseq-spreadsheet-template copo-tooltip\" data-tour-id=\"new_spreadsheet_title_button\">         <i class=\"icon table sign\"></i>     </button>",
            additional_attr="",
        )
        new_local_file = TitleButton().create_title_button(
            name="new_local_file",
            template="<button title=\"Add file by browsing local file system\"             class=\"big circular ui icon primary button new-local-file copo-tooltip\" data-tour-id=\"new_file_button_local\">         <i class=\"icon desktop sign\"></i>     </button>",
            additional_attr="",
        )
        new_terminal_file = TitleButton().create_title_button(
            name="new_terminal_file",
            template="<button title=\"Add file by terminal\"             class=\"big circular ui icon primary button new-terminal-file copo-tooltip\"  data-tour-id=\"new_file_button_terminal\">         <i class=\"icon terminal sign\"></i>     </button>",
            additional_attr="",
        )
        new_reads_spreadsheet_template = TitleButton().create_title_button(
            name="new_reads_spreadsheet_template",
            template="<button style=\"display: inline\" title=\"Add reads from spreadsheet\"             class=\"big circular ui icon button new-reads-spreadsheet-template copo-tooltip\" data-tour-id=\"new_spreadsheet_title_button\">         <i class=\"icon table sign\"></i>     </button>",
            additional_attr="",
        )
        new_general_sample_spreadsheet_template = TitleButton().create_title_button(
            name="new_general_sample_spreadsheet_template",
            template="<button style=\"display: inline\" title=\"Add or update samples from spreadsheet\"             class=\"big circular ui icon button new-general-sample-spreadsheet-template copo-tooltip\" data-tour-id=\"new_spreadsheet_title_button\">         <i class=\"icon table sign\"></i>     </button>",
            additional_attr="",
        )
        new_schema_spreadsheet_template = TitleButton().create_title_button(
            name="new_schema_spreadsheet_template",
            template="<button style=\"display: inline\" title=\"Add study from spreadsheet\"             class=\"big circular ui icon button new-schema-records-spreadsheet-template copo-tooltip\" data-tour-id=\"new_spreadsheet_title_button\">         <i class=\"icon table sign\"></i>     </button>",
            additional_attr="",
        )
        new_samples_spreadsheet_template = TitleButton().create_title_button(
            name="new_samples_spreadsheet_template",
            template="<button   title=\"Add or update samples from spreadsheet\"             class=\"big circular ui icon button new-samples-spreadsheet-template copo-tooltip\" data-tour-id=\"new_samples_button\">         <i class=\"icon table sign\"></i>     </button>",
            additional_attr="",
        )
        new_component_template = TitleButton().create_title_button(
            name="new_component_template",
            template="<button title=\"Add record\"             class=\"big circular ui icon primary button new-component-template copo-tooltip\" data-tour-id=\"new_component_title_button\">         <i class=\"icon add sign\"></i>     </button>",
            additional_attr="",
        )
        quick_tour_template = TitleButton().create_title_button(
            name="quick_tour_template",
            template="<button title=\"Take a tour of this page\"             class=\"big circular ui icon orange button start-tour quick-tour-template copo-tooltip\" data-tour-id=\"quick_tour_title_button\">         <i class=\"icon lightbulb\"></i>     </button>",
            additional_attr="",
        )

        self.stdout.write("Title Button Added")
        records = TitleButton.objects.all()

        for record in records:
            self.stdout.write(record.name)

        self.stdout.write("Setup Completed")

        self.stdout.write("Removing Component")
        Component().remove_all_components()
        self.stdout.write("Adding Component")

        # Components
        files = Component().create_component(
            name="files",
            title="Data files",
            widget_icon="file",
            widget_colour="blue",
            widget_icon_class="fa fa-folder-open",
            material_icon="folder_open",
            table_id="files_table",
            reverse_url="copo_file:copo_files",
            subtitle="",
            button_label="Data files",
            show_count=True,
        )

        sample = Component().create_component(
            name="sample",
            title="Samples",
            widget_icon="lab",
            widget_colour="olive",
            widget_icon_class="fa fa-vial",
            material_icon="labs",
            table_id="sample_table",
            reverse_url="copo_sample:copo_samples",
            subtitle="",
            button_label="Samples",
            show_count=True,
        )

        general_sample = Component().create_component(
            name="general_sample",
            title="Samples",
            widget_icon="lab",
            widget_colour="olive",
            widget_icon_class="fa fa-vial",
            material_icon="labs",
            table_id="sample_table",
            reverse_url="copo_sample:copo_general_samples",
            subtitle="#component_subtitle",
            button_label="Samples",
            show_count=True,
        )

        read = Component().create_component(
            name="read",
            title="Reads",
            widget_icon="dna",
            widget_colour="orange",
            widget_icon_class="fa fa-microscope",
            material_icon="genetics",
            table_id="read_table",
            reverse_url="copo_read_submission:copo_reads",
            subtitle="#component_subtitle",
            button_label="Reads",
            show_count=True,
        )

        reads_schema = Component().create_component(
            name="reads_schema",
            title="Reads",
            widget_icon="dna",
            widget_colour="orange",
            widget_icon_class="fa fa-microscope",
            material_icon="genetics",
            table_id="schema_records_table",
            reverse_url="copo_schema_submission:copo_schema_component",
            subtitle="#component_subtitle",
            schema_name="COPO_READ",
            upload_folder="read",
            base_component="schema_records",
            button_label="Reads",
            show_count=True,
        )

        singlecell = Component().create_component(
            name="singlecell",
            title="Single-cell",
            widget_icon="microscope",
            widget_colour="green",
            widget_icon_class="fa fa-microscope",
            material_icon="microbiology",
            table_id="schema_records_table",
            reverse_url="copo_schema_submission:copo_schema_component",
            subtitle="#component_subtitle",
            schema_name="COPO_SINGLE_CELL",
            upload_folder="singlecell",
            base_component="schema_records",
            button_label="Single-cell",
            show_count=True,
        )

        lims_integration = Component().create_component(
            name="lims_integration",
            title="LIMS integration",
            widget_icon="clipboard list",
            widget_colour="grey",
            widget_icon_class="fa fa-clipboard-list",
            material_icon="lab_profile",
            table_id="schema_records_table",
            reverse_url="copo_schema_submission:copo_schema_component",
            subtitle="#component_subtitle",
            schema_name="EI_EDP",
            upload_folder="lims",
            base_component="schema_records",
            button_label="LIMS",
            show_count=True,
        )

        assembly = Component().create_component(
            name="assembly",
            title="Assemblies",
            widget_icon="puzzle piece",
            widget_colour="violet",
            widget_icon_class="fa fa-layer-group",
            material_icon="layers",
            table_id="assembly_table",
            reverse_url="copo_assembly_submission:copo_assembly",
            subtitle="",
            button_label="Assemblies",
            show_count=True,
        )

        seqannotation = Component().create_component(
            name="seqannotation",
            title="Annotations",
            widget_icon="tag",
            widget_colour="yellow",
            widget_icon_class="fa fa-file-lines",
            material_icon="edit_note",
            table_id="seqannotation_table",
            reverse_url="copo_seq_annotation_submission:copo_seq_annotation",
            subtitle="",
            button_label="Annotations",
            show_count=True,
        )

        taggedseq = Component().create_component(
            name="taggedseq",
            title="Barcoding manifests",
            widget_icon="barcode",
            widget_colour="red",
            widget_icon_class="fa fa-barcode",
            material_icon="barcode",
            table_id="tagged_seq_table",
            reverse_url="copo_barcoding_submission:copo_taggedseq",
            subtitle="#component_subtitle",
            button_label="Barcoding",
            show_count=True,
        )

        rembi = Component().create_component(
            name="rembi",
            title="Images",
            widget_icon="image",
            widget_colour="teal",
            widget_icon_class="fa fa-images",
            material_icon="photo_library",
            table_id="schema_records_table",
            reverse_url="copo_schema_submission:copo_schema_component",
            subtitle="#component_subtitle",
            schema_name="COPO_IMAGE_REMBI",
            upload_folder="images",
            base_component="schema_records",
            button_label="Images",
            show_count=True,
        )

        stx_fish = Component().create_component(
            name="stx_fish",
            title="Spatial Transcriptomics",
            widget_icon="image",
            widget_colour="violet",
            widget_icon_class="fa fa-flask",
            material_icon="biotech",
            table_id="schema_records_table",
            reverse_url="copo_schema_submission:copo_schema_component",
            subtitle="#component_subtitle",
            schema_name="COPO_IMAGE_STX_FISH",
            upload_folder="images",
            base_component="schema_records",
            button_label="Spatial (image)",
            show_count=True,
        )

        accessions = Component().create_component(
            name="accessions",
            title="Accessions",
            widget_icon="database",
            widget_colour="pink",
            widget_icon_class="fa fa-database",
            material_icon="storage",
            table_id="accessions_table",
            reverse_url="copo_accession:copo_accessions",
            subtitle="",
            button_label="Accessions",
            show_count=False,
        )

        accessions_schema = Component().create_component(
            name="accessions_schema",
            title="Accessions",
            widget_icon="database",
            widget_colour="pink",
            widget_icon_class="fa fa-database",
            material_icon="storage",
            table_id="accessions_schema_table",
            reverse_url="copo_accessions_schema:copo_accessions_schema",
            subtitle="#component_subtitle",
            button_label="Accessions",
            show_count=False,
        )

        profile = Component().create_component(
            name="profile",
            title="Work profiles",
            widget_icon="",
            widget_colour="",
            widget_icon_class="",
            table_id="copo_profiles_table",
            reverse_url="",
            subtitle="#component_subtitle",
            button_label="",
            show_count=False,
        )

        # Assign record action buttons and title buttons to components
        assembly.recordaction_buttons.set(
            [
                add_record_all,
                edit_record_single,
                delete_record_multi,
                submit_assembly_multi,
            ]
        )
        assembly.title_buttons.set([new_component_template, quick_tour_template])

        taggedseq.recordaction_buttons.set(
            [
                download_tagged_seq_manifest_single,
                delete_record_multi,
                submit_tagged_seq_multi,
            ]
        )
        taggedseq.title_buttons.set(
            [
                new_taggedseq_spreadsheet_template,
                download_blank_manifest_template,
                quick_tour_template,
            ]
        )

        files.recordaction_buttons.set(
            [add_local_all, add_terminal_all, delete_record_multi]
        )
        files.title_buttons.set(
            [new_local_file, new_terminal_file, quick_tour_template]
        )

        seqannotation.recordaction_buttons.set(
            [
                add_record_all,
                edit_record_single,
                delete_record_multi,
                submit_annotation_multi,
            ]
        )
        seqannotation.title_buttons.set([new_component_template, quick_tour_template])

        general_sample.recordaction_buttons.set(
            [
                download_general_sample_manifest_single,
                delete_sample_multi,
                submit_sample_multi,
            ]
        )
        general_sample.title_buttons.set(
            [
                new_general_sample_spreadsheet_template,
                download_blank_manifest_template,
                quick_tour_template,
            ]
        )

        read.recordaction_buttons.set([delete_read_multi, submit_read_multi])
        read.title_buttons.set(
            [
                new_reads_spreadsheet_template,
                download_blank_manifest_template,
                quick_tour_template,
            ]
        )

        singlecell.recordaction_buttons.set(
            [delete_schema_multi, download_schema_manifest_single]
        )
        singlecell.title_buttons.set(
            [
                new_schema_spreadsheet_template,
                download_blank_manifest_template,
                quick_tour_template,
            ]
        )

        reads_schema.recordaction_buttons.set(
            [
                delete_schema_multi,
                download_schema_manifest_single,
            ]
        )
        reads_schema.title_buttons.set(
            [
                new_schema_spreadsheet_template,
                download_blank_manifest_template,
                quick_tour_template,
            ]
        )

        lims_integration.title_buttons.set(
            [
                new_schema_spreadsheet_template,
                download_blank_manifest_template,
                quick_tour_template,
            ]
        )

        rembi.recordaction_buttons.set(
            [delete_schema_multi, download_schema_manifest_single]
        )
        rembi.title_buttons.set(
            [
                new_schema_spreadsheet_template,
                download_blank_manifest_template,
                quick_tour_template,
            ]
        )

        stx_fish.recordaction_buttons.set(
            [delete_schema_multi, download_schema_manifest_single]
        )
        stx_fish.title_buttons.set(
            [
                new_schema_spreadsheet_template,
                download_blank_manifest_template,
                quick_tour_template,
            ]
        )

        sample.recordaction_buttons.set(
            [
                download_sample_manifest_single,
                download_permits_multiple,
                view_images_multiple,
            ]
        )
        sample.title_buttons.set(
            [
                new_samples_spreadsheet_template,
                download_blank_manifest_template,
                download_sop,
                accept_reject_samples,
                quick_tour_template,
            ]
        )

        accessions.title_buttons.set(
            [
                copo_accessions,
                accept_reject_samples,
                tol_inspect,
                tol_inspect_gal,
                quick_tour_template,
            ]
        )

        # profile.recordaction_buttons.set([releasestudy]) # Add 'Release study' button to all profiles
        profile.title_buttons.set([new_component_template, quick_tour_template])

        # Assign tour configs and descriptions to components
        self.stdout.write('\nAdding tour configs to components ')
        self._set_component_tour_config()
        self._set_component_descriptions()

        # Confirm components setup
        self.stdout.write("Components Added")
        records = Component.objects.all()

        for record in records:
            self.stdout.write(record.name)

        self.stdout.write("Removing Existing Profile Types ")
        ProfileType().remove_all_profile_types()

        # Add Profile types
        self.stdout.write("Adding Profile Types")

        erga = ProfileType().create_profile_type(
            type="erga",
            description="European Reference Genome Atlas (ERGA) — generating reference genomes for European biodiversity",
            widget_colour="#e25098",
            is_dtol_profile=True,
            is_permission_required=True,
            is_sample_released_on_submission=False,
            post_save_action="src.apps.copo_profile.utils.profile_utils.post_save_dtol_profile",
            pre_save_action="src.apps.copo_profile.utils.profile_utils.pre_save_erga_profile",
            tour_id="profile_title publish_profile",
        )
        asg = ProfileType().create_profile_type(
            type="asg",
            description="Aquatic Symbiosis Genomics (ASG) — sequencing genomes of aquatic symbiotic organisms",
            widget_colour="#8060d0",
            is_dtol_profile=True,
            is_permission_required=True,
            is_sample_released_on_submission=False,
            post_save_action="src.apps.copo_profile.utils.profile_utils.post_save_dtol_profile",
            tour_id="profile_title publish_profile",
        )
        dtolenv = ProfileType().create_profile_type(
            type="dtolenv",
            description="Darwin Tree of Life Environmental Samples (DTOLENV) — environmental and metagenomic samples for DToL",
            widget_colour="#f0a44a",
            is_dtol_profile=True,
            is_permission_required=True,
            is_sample_released_on_submission=False,
            tour_id="profile_title publish_profile",
        )
        dtol = ProfileType().create_profile_type(
            type="dtol",
            description="Darwin Tree of Life (DTOL) — sequencing all eukaryotic species in Britain and Ireland",
            widget_colour="#4cc86c",
            is_dtol_profile=True,
            is_permission_required=True,
            is_sample_released_on_submission=False,
            post_save_action="src.apps.copo_profile.utils.profile_utils.post_save_dtol_profile",
            tour_id="profile_title publish_profile",
        )
        genomics = ProfileType().create_profile_type(
            type="genomics",
            description="Genomics — standalone genomics profiles for general submissions",
            widget_colour="#4db8a8",
            is_dtol_profile=False,
            is_permission_required=False,
            is_sample_released_on_submission=False,
            is_deprecated=True,
        )

        biodata = ProfileType().create_profile_type(
            type="biodata",
            description="Biodata — general-purpose profiles for biological data submissions",
            widget_colour="#5cbce8",
            is_dtol_profile=False,
            is_permission_required=False,
            is_sample_released_on_submission=False,
            tour_id="profile_title",
        )

        edp = ProfileType().create_profile_type(
            type="ei_edp",
            description="Earlham Data Portal (EDP)",
            widget_colour="#FF0000",
            is_dtol_profile=False,
            is_permission_required=True,
            is_sample_released_on_submission=True,  # Samples are automatically released upon submission for EDP profiles
            pre_save_action="src.apps.ei_edp.utils.edp_utils.pre_save_edp_profile",
            post_save_action="src.apps.ei_edp.utils.edp_utils.post_save_edp_profile",
            post_delete_action="src.apps.ei_edp.utils.edp_utils.post_delete_edp_profile",
            tour_id="profile_title",
        )

        # Assign components to profile types
        erga.components.set(
            [files, sample, read, assembly, seqannotation, taggedseq, accessions]
        )
        asg.components.set(
            [files, sample, read, assembly, seqannotation, taggedseq, accessions]
        )
        dtolenv.components.set(
            [files, sample, read, assembly, seqannotation, taggedseq, accessions]
        )
        dtol.components.set(
            [files, sample, read, assembly, seqannotation, taggedseq, accessions]
        )
        genomics.components.set(
            [
                files,
                general_sample,
                read,
                assembly,
                seqannotation,
                accessions,
            ]
        )
        biodata.components.set(
            [
                files,
                general_sample,
                reads_schema,
                singlecell,
                rembi,
                stx_fish,
                accessions_schema,
            ]
        )

        edp.components.set(
            [
                general_sample,
                lims_integration,
                accessions_schema,
            ]
        )

        # Assign action buttons to profile types
        erga.action_buttons.set([releasestudy])
        asg.action_buttons.set([releasestudy])
        dtolenv.action_buttons.set([releasestudy])
        dtol.action_buttons.set([releasestudy])
        genomics.action_buttons.set([releasestudy])
        biodata.action_buttons.set([])
        edp.action_buttons.set([register_samples, link_existing_samples])
        self.stdout.write(
            self.style.SUCCESS(f'Assigned action buttons to profile types\n\n')
        )

        # Define associated profile types
        at_asg = AssociatedProfileType.objects.get(name="ASG")
        at_bge = AssociatedProfileType.objects.get(name="BGE")
        at_bioblitz = AssociatedProfileType.objects.get(name="BIOBLITZ")
        at_cbp = AssociatedProfileType.objects.get(name="CBP")
        at_dtol = AssociatedProfileType.objects.get(name="DTOL")
        at_dtolenv = AssociatedProfileType.objects.get(name="DTOL_ENV")
        at_erga = AssociatedProfileType.objects.get(name="ERGA")
        at_erga_pilot = AssociatedProfileType.objects.get(name="ERGA_PILOT")
        at_erga_community = AssociatedProfileType.objects.get(name="ERGA_COMMUNITY")
        at_pop_genomics = AssociatedProfileType.objects.get(name="POP_GENOMICS")
        at_sanger = AssociatedProfileType.objects.get(name="SANGER")

        # Assign associated profile types to profile types
        erga.associated_profile_types.set(
            [
                at_bge,
                at_bioblitz,
                at_cbp,
                at_erga_pilot,
                at_erga_community,
                at_pop_genomics,
                at_sanger,
            ]
        )
        asg.associated_profile_types.set([at_asg])
        dtolenv.associated_profile_types.set([at_dtolenv])
        dtol.associated_profile_types.set([at_dtol])

        self.stdout.write("Profile Types Added")
        records = ProfileType.objects.all()

        for record in records:
            self.stdout.write(record.type)

        # refresh the schema in case it changes the schema
        DataSchemas.refresh()
