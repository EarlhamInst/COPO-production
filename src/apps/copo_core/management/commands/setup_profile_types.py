from typing import Any

from django.core.management.base import BaseCommand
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

 id |   type   |                     description                     | widget_colour | is_dtol_profile | is_permission_required 
----+----------+-----------------------------------------------------+---------------+-----------------+------------------------
  1 | asg      | Aquatic Symbiosis Genomics (ASG)                    | #5829bb       | t               | t
  2 | dtol     | Darwin Tree of Life (DTOL)                          | #16ab39       | t               | t
  3 | dtolenv  | Darwin Tree of Life Environmental Samples (DTOLENV) | #fb7d0d       | t               | t
  4 | erga     | European Reference Genome Atlas (ERGA)              | #E61A8D       | t               | t
  5 | genomics | Genomics                                            | #009c95       | f               | f
  6 | test     | Test New Profile                                    | violet        | f               | t

'''

"""
*** Component ***

 id |         name         |        title         | widget_icon  | widget_colour | widget_icon_class  |      table_id       |                    reverse_url                     |      subtitle       
----+----------------------+----------------------+--------------+---------------+--------------------+---------------------+----------------------------------------------------+---------------------
  1 | accessions           | Accessions           | sitemap      | pink          | fa fa-sitemap      | accessions_table    | copo_accession:copo_accessions                     | 
  2 | accessions_dashboard | Accessions           | pink         |               | fa fa-sitemap      | accessions_table    | copo_accession:copo_accessions                     | 
  3 | assembly             | Assembly             | puzzle piece | violet        | fa fa-puzzle-piece | assembly_table      | copo_assembly_submission:copo_assembly             | 
  4 | files                | Files                | file         | blue          | fa fa-file         | files_table         | copo_file:copo_files                               | 
  5 | general_sample       | Samples              | filter       | olive         | fa fa-filter       | sample_table        | copo_sample:copo_general_samples                   | #component_subtitle
  6 | rembi                | REMBI                | image        | coral-pink    | fa fa-image        | images_table        | copo_schema_submission:copo_schema_component  | #component_subtitle
  7 | stx_fish             | ST FISH              | image        | terra-cotta   | fa fa-image        | images_table        | copo_schema_submission:copo_schema_component  | #component_subtitle
  8 | profile              | Work Profiles        |              |               |                    | copo_profiles_table |                                                    | #component_subtitle
  9 | read                 | Reads                | dna          | orange        | fa fa-dna          | read_table          | copo_read_submission:copo_reads                    | #component_subtitle
 10 | sample               | Samples              | filter       | olive         | fa fa-filter       | sample_table        | copo_sample:copo_samples                           | 
 11 | seqannotation        | Annotations          | tag          | yellow        | fa fa-tag          | seqannotation_table | copo_seq_annotation_submission:copo_seq_annotation | 
 12 | singlecell           | Single-cell          | dna          | green         | fa fa-dna          | singlecell_table    | copo_schema_submission:copo_schema_component  | #component_subtitle
 13 | taggedseq            | Barcoding Manifests  | barcode      | red           | fa fa-barcode      | tagged_seq_table    | copo_barcoding_submission:copo_taggedseq           | #component_subtitle
"""

"""
** RecordActionButton ***

 id |              name                       |                   title                                         |          label           |  type  |                                     error_message                                     |      icon_class       |          action          | icon_colour 
----+-----------------------------------------+-----------------------------------------------------------------+--------------------------+--------+---------------------------------------------------------------------------------------+-----------------------+--------------------------+-------------
  1 | add_local_all                           | Add file by browsing local file system                          | Add                      |        | Add file by browsing local file system                                                | fa fa-desktop         | add_files_locally        | blue
  2 | add_record_all                          | Add record                                                      | Add                      |        |                                                                                       | fa fa-plus            | add                      | blue
  3 | add_terminal_all                        | Add file by terminal                                            | Add                      |        |                                                                                       | fa fa-terminal        | add_files_by_terminal    | blue
  4 | delete_images_multi                     | Delete records                                                  | Delete                   | multi  | Please select one or more records to delete                                           | fa fa-trash-can       | delete_images            | red
  5 | delete_read_multi                       | Delete records                                                  | Delete                   | multi  | Please select one or more records to delete                                           | fa fa-trash-can       | delete_read              | red
  6 | delete_record_multi                     | Delete records                                                  | Delete                   | multi  | Please select one or more records to delete                                           | fa fa-trash-can       | validate_and_delete      | red
  7 | delete_singlecell_multi                 | Delete records                                                  | Delete                   | multi  | Please select one or more records to delete                                           | fa fa-trash-can       | delete_singlecell        | red
  8 | download_general_sample_manifest_single | Download Sample Manifest                                        | Download sample manifest | single | Please select one of samples in the manifest to download                              | fa fa-download        | download-sample-manifest | blue
  9 | download_permits_multiple               | Download Permits                                                | Download permits         | multi  | Please select one or more sample records from the table shown to download permits for | fa fa-download        | download-permits         | orange
 10 | download_sample_manifest_single         | Download Sample Manifest                                        | Download sample manifest | single | Please select one of samples in the manifest to download                              | fa fa-download        | download-sample-manifest | blue
 11 | edit_record_single                      | Edit record                                                     | Edit                     | single | Please select a record to edit                                                        | fa fa-pencil-square-o | edit                     | green
 12 | publish_singlecell_single_ena           | Publish record to ENA                                           | Publish to ENA           | single | Please select one record to publish                                                   | fa fa-info-circle     | publish_singlecell_ena   | teal
 13 | publish_singlecell_single_zenodo        | Publish record to Zenodo                                        | Publish to Zenodo        | single | Please select one record to publish                                                   | fa fa-info-circle     | publish_singlecell_zenodo| blue
 14 | releasestudy                            | Release Study                                                   | Release Study            | single |                                                                                       | fa fa-globe           | release_study            | blue
 15 | submit_annotation_multi                 | Submit Annotation                                               | Submit                   | multi  | Please select one or more record to submit                                            | fa fa-info            | submit_annotation        | teal
 16 | submit_assembly_multi                   | Submit Assembly                                                 | Submit                   | multi  | Please select one or more record to submit                                            | fa fa-info            | submit_assembly          | teal
 17 | submit_read_multi                       | Submit Read                                                     | Submit                   | multi  | Please select one or more record to submit                                            | fa fa-info            | submit_read              | teal
 18 | submit_singlecell_single_ena            | Submit a record along with its associated data files to ENA     | Submit to ENA            | single | Please select one record to submit                                                    | fa fa-info-circle     | submit_singlecell_ena    | teal
 19 | submit_singlecell_single_zenodo         | Submit a record along with its associated data files to Zenodo  | Submit to Zenodo         | single | Please select one record to submit                                                    | fa fa-info-circle     | submit_singlecell_zenodo | blue
 20 | submit_tagged_seq_multi                 | Submit Tagged Sequence                                          | Submit                   | multi  | Please select one or more record to submit                                            | fa fa-info            | submit_tagged_seq        | teal
 21 | view_images_multiple                    | View Images                                                     | View images              | multi  | Please select one or more sample records from the table shown to view images for      | fa fa-eye             | view-images              | teal  
"""

"""
*** TitleButton ***

 id |                name                     |                                                                                                                        template                                                                                                                                                                                 |     additional_attr      
----+-----------------------------------------+-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------+--------------------------
  1 | accept_reject_samples                   | <button style="display: none" title="Accept/Reject TOL Samples"             class="big circular ui icon teal button accept_reject_samples copo-tooltip">         <i class="icon tasks sign"></i>     </button>                                                                                                  | 
  2 | copo_accessions                         | <button style="display: none" title="View Accessions Dashboard"             class="big circular ui icon pink button copo_accessions copo-tooltip">         <i class="icon sitemap"></i>     </button>                                                                                                           | 
  3 | download_blank_manifest_template        | <a title="Download Blank Manifest Template"             class="big circular ui icon brown button download-blank-manifest-template copo-tooltip" target="_blank">         <i class="icon download sign"></i>     </a>                                                                                           | href:#blank_manifest_url
  4 | download_general_sample_manifest_single | <button style="display: inline" title="Download Sample Manifest" label="Download sample manifest" type="single" error_message="Please select one of samples in the manifest to download" class="big circular ui icon button download-sample-manifest copo-tooltip"> <i class="icon download sign"></i></button> | 
  5 | download_sop                            | <a title="Download Standard Operating Procedure (SOP)"         class="big circular ui icon yellow button download-sop copo-tooltip" target="_blank">         <i class="icon download sign"></i>     </a>                                                                                                        | href:#sop_url
  6 | new_component_template                  | <button title="Add record"             class="big circular ui icon primary button new-component-template copo-tooltip">         <i class="icon add sign"></i>     </button>                                                                                                                         | 
  7 | new_image_spreadsheet_template          | <button style="display: inline" title="Add study from Image Spreadsheet"  class="big circular ui icon button new-singlecell-spreadsheet-template copo-tooltip"> <i class="icon table sign"></i></button>                                                                                                        | 
  8 | new_local_file                          | <button title="Add file by browsing local file system"             class="big circular ui icon primary button new-local-file copo-tooltip">         <i class="icon desktop sign"></i>     </button>                                                                                                         | 
  9 | new_reads_spreadsheet_template          | <button style="display: inline" title="Add Reads from Read Spreadsheet"             class="big circular ui icon button new-reads-spreadsheet-template copo-tooltip">         <i class="icon table sign"></i>     </button>                                                                                    | 
 10 | new_samples_spreadsheet_template        | <button   title=" or update samples from spreadsheet"             class="big circular ui icon button new-samples-spreadsheet-template copo-tooltip">         <i class="icon table sign"></i>     </button>                                                                                                    | 
 11 | new_singlecell_spreadsheet_template     | <button style="display: inline" title="Add study from Single-cell Spreadsheet" class="big circular ui icon button new-singlecell-spreadsheet-template copo-tooltip"> <i class="icon table sign"></i></button>                                                                                                   | 
 12 | new_taggedseq_spreadsheet_template      | <button style="display: inline" title="Add Tagged Sequences from Tagged Sequence Spreadsheet"             class="big circular ui icon button new-taggedseq-spreadsheet-template copo-tooltip">         <i class="icon table sign"></i>     </button>                                                         | 
 13 | new_terminal_file                       | <button title="Add file by terminal"             class="big circular ui icon primary button new-terminal-file copo-tooltip">         <i class="icon terminal sign"></i>     </button>                                                                                                                       | 
 14 | quick_tour_template                     | <button title="Quick tour"             class="big circular ui icon orange button start-tour quick-tour-template copo-tooltip">         <i class="icon lightbulb"></i>     </button>                                                                                                                             | 
 15 | tol_inspect                             | <button style="display: none" title="Inspect TOL"             class="big circular ui icon yellow button tol_inspect copo-tooltip">         <i class="icon clipboard list"></i>     </button>                                                                                                                    | 
 16 | tol_inspect_gal                         | <button class="big circular ui icon green button tol_inspect_gal copo-tooltip" title="Inspect TOL by GAL">         <i class="icon building"></i>     </button>                                                                                                                                                  | 
"""


# The class must be named Command, and subclass BaseCommand
class Command(BaseCommand):
    # Show this when the user types help
    help = "Add profile type definition to the database"

    def __init__(self):
        super().__init__()

    def _set_component_tour_config(self):
        '''
        Assign or update a quick page tour configuration for a component
        by loading the configs from 'profile_components_tour_config' file
        '''
        try:
            count = 0
            for component_name, config in COMPONENTS_TOUR_CONFIG.items():
                component = Component.objects.get(
                    name=component_name,
                )
                component.tour_config = config
                component.save()
                count += 1

            self.stdout.write(
                self.style.SUCCESS(f'Added {count} tour configs to components\n\n')
            )
        except Component.DoesNotExist:
            self.stdout.write(
                self.style.WARNING(
                    f"Component '{component_name}' not found. Skipping tour config load."
                )
            )
        except Exception as e:
            self.stdout.write(self.style.ERROR(f'Error: {e}'))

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

        publish_singlecell_single_ena = (
            RecordActionButton().create_record_action_button(
                name="publish_singlecell_single_ena",
                title="Publish record to ENA",
                label="Publish to ENA",
                type="single",
                error_message="Please select one record to publish",
                icon_class="fa fa-globe",
                action="publish_singlecell_ena",
                icon_colour="teal",
                tour_id="publish_record_button publish_study",
            )
        )

        publish_singlecell_single_zenodo = (
            RecordActionButton().create_record_action_button(
                name="publish_singlecell_single_zenodo",
                title="Publish record to Zenodo",
                label="Publish to Zenodo",
                type="single",
                error_message="Please select one record to publish",
                icon_class="fa fa-globe",
                action="publish_singlecell_zenodo",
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
        submit_singlecell_single_sapio = (
            RecordActionButton().create_record_action_button(
                name="submit_singlecell_single_sapio",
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

        download_singlecell_manifest_single = RecordActionButton().create_record_action_button(
            name="download_singlecell_manifest_single",
            title="Download manifest",
            label="Download manifest",
            type="single",
            error_message="Please select one of studies in the manifest to download",
            icon_class="fa fa-download",
            action="download-singlecell-manifest",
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

        delete_singlecell_multi = RecordActionButton().create_record_action_button(
            name="delete_singlecell_multi",
            title="Delete records",
            label="Delete",
            type="multi",
            error_message="Please select one or more records to delete",
            icon_class="fa fa-trash-can",
            action="delete_singlecell",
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
            tour_id="submit_record_button",
        )

        submit_singlecell_single_ena = RecordActionButton().create_record_action_button(
            name="submit_singlecell_single_ena",
            title="Submit a record along with its associated data files to ENA",
            label="Submit to ENA",
            type="single",
            error_message="Please select one record to submit",
            icon_class="fa fa-paper-plane",
            action="submit_singlecell_ena",
            icon_colour="teal",
            tour_id="submit_record_button",
        )

        submit_singlecell_single_zenodo = (
            RecordActionButton().create_record_action_button(
                name="submit_singlecell_single_zenodo",
                title="Submit a record along with its associated data files to Zenodo",
                label="Submit to Zenodo",
                type="single",
                error_message="Please select one record to submit",
                icon_class="fa fa-paper-plane",
                action="submit_singlecell_zenodo",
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
        new_singlecell_spreadsheet_template = TitleButton().create_title_button(
            name="new_singlecell_spreadsheet_template",
            template="<button style=\"display: inline\" title=\"Add study from spreadsheet\"             class=\"big circular ui icon button new-singlecell-spreadsheet-template copo-tooltip\" data-tour-id=\"new_spreadsheet_title_button\">         <i class=\"icon table sign\"></i>     </button>",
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
            table_id="singlecell_table",
            reverse_url="copo_schema_submission:copo_schema_component",
            subtitle="#component_subtitle",
            schema_name="COPO_READ",
            upload_folder="read",
            base_component="singlecell",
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
            table_id="singlecell_table",
            reverse_url="copo_schema_submission:copo_schema_component",
            subtitle="#component_subtitle",
            schema_name="COPO_SINGLE_CELL",
            upload_folder="singlecell",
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
            table_id="singlecell_table",
            reverse_url="copo_schema_submission:copo_schema_component",
            subtitle="#component_subtitle",
            schema_name="EI_EDP",
            upload_folder="lims",
            base_component="singlecell",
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
            table_id="singlecell_table",
            reverse_url="copo_schema_submission:copo_schema_component",
            subtitle="#component_subtitle",
            schema_name="COPO_IMAGE_REMBI",
            upload_folder="images",
            base_component="singlecell",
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
            table_id="singlecell_table",
            reverse_url="copo_schema_submission:copo_schema_component",
            subtitle="#component_subtitle",
            schema_name="COPO_IMAGE_STX_FISH",
            upload_folder="images",
            base_component="singlecell",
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
            [delete_singlecell_multi, download_singlecell_manifest_single]
        )
        singlecell.title_buttons.set(
            [
                new_singlecell_spreadsheet_template,
                download_blank_manifest_template,
                quick_tour_template,
            ]
        )

        reads_schema.recordaction_buttons.set(
            [
                delete_singlecell_multi,
                download_singlecell_manifest_single,
            ]
        )
        reads_schema.title_buttons.set(
            [
                new_singlecell_spreadsheet_template,
                download_blank_manifest_template,
                quick_tour_template,
            ]
        )

        lims_integration.title_buttons.set(
            [
                new_singlecell_spreadsheet_template,
                download_blank_manifest_template,
                quick_tour_template,
            ]
        )

        rembi.recordaction_buttons.set(
            [delete_singlecell_multi, download_singlecell_manifest_single]
        )
        rembi.title_buttons.set(
            [
                new_singlecell_spreadsheet_template,
                download_blank_manifest_template,
                quick_tour_template,
            ]
        )

        stx_fish.recordaction_buttons.set(
            [delete_singlecell_multi, download_singlecell_manifest_single]
        )
        stx_fish.title_buttons.set(
            [
                new_singlecell_spreadsheet_template,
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
