# module provides a lookup service for various resources

import os


from .resolver import RESOLVER

# Minimum field lengths enforced at manifest upload time and during ENA submission.
PROFILE_TITLE_MIN_LENGTH = 20
PROFILE_DESCRIPTION_MIN_LENGTH = 20

# •••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••#
# DB_TEMPLATES dictionary provides paths to database templates
DB_TEMPLATES = {
    'COPO_GROUP': os.path.join(RESOLVER['schemas_copo'], 'copo_group.json'),
}

# SRA_SETTINGS PATHS
SRA_SETTINGS = os.path.join(RESOLVER['schemas_generic'], 'sra_settings.json')
SRA_SUBMISSION_TEMPLATE = os.path.join(RESOLVER['schemas_generic'], 'submission.xml')
SRA_SUBMISSION_MODIFY_TEMPLATE = os.path.join(
    RESOLVER['schemas_generic'], 'submission_modify.xml'
)
SRA_PROJECT_TEMPLATE = os.path.join(RESOLVER['schemas_generic'], 'project.xml')
SRA_SAMPLE_TEMPLATE = os.path.join(RESOLVER['schemas_generic'], 'sample.xml')
SRA_EXPERIMENT_TEMPLATE = os.path.join(RESOLVER['schemas_generic'], 'experiment.xml')
SRA_RUN_TEMPLATE = os.path.join(RESOLVER['schemas_generic'], 'run.xml')

# ENA CLI PATH
ENA_CLI = os.path.join(RESOLVER['ena_cli'], 'webin-cli.jar')

# •••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••#
# API_RETURN_TEMPLATES dictionary provides paths to api return templates
API_RETURN_TEMPLATES = {
    'WRAPPER': os.path.join(RESOLVER['api_return_templates'], 'template_wrapper.json'),
    'PERSON': os.path.join(RESOLVER['api_return_templates'], 'person.json'),
    'SAMPLE': os.path.join(RESOLVER['api_return_templates'], 'sample.json'),
    'SOURCE': os.path.join(RESOLVER['api_return_templates'], 'source.json'),
}

# •••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••#
# API_ERRORS dictionary provides paths to api return templates
API_ERRORS = {
    'NOT_FOUND': 'resource not found',
    'INVALID_PARAMETER': 'badly formed parameter',
}

# •••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••#

# path to UI mapping schemas:
UI_CONFIG_MAPPINGS = os.path.join(RESOLVER['uimodels_copo'], 'mappings')

# path to mapping based on schema version:
UI_CONFIG_MAPPINGS_BASED_ON_SCHEMA_VERSION = os.path.join(RESOLVER['isa_mappings'])


# •••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••#
# ATTRIBUTE_MAPPINGS dictionary holds mappings from one schema element to another
ATTRIBUTE_MAPPINGS = {
    'isa_xml': {
        'label': 'header',
        'control': 'data-type',
        'required': 'is-required',
        'hidden': 'is-hidden',
        'default_value': '',
        'option_values': '',
        'help_tip': '',
    },
}

# •••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••#
# CONTROL_MAPPINGS dictionary holds mappings between elements in different schemas
CONTROL_MAPPINGS = {
    'isa_xml': {
        'String': 'text',
        'Long String': 'textarea',
        'List': 'select',
        # 'Ontology term':?
    }
}


# •••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••#
# specifies file paths holding the configs for wizard stages:
WIZARD_FILES = {
    'sample_details': os.path.join(RESOLVER['isa_mappings'], 'sample.json'),
}


# •••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••••#

DTOL_SAMPLE_COLLECTION_LOCATION_STATEMENT = {
    "__SPAIN__": "The biological material collected in Spain, and used to generate digital sequences, was retrieved from \
wildlife taxa regulated by the Spanish Royal Decree 124/2017 (https://www.boe.es/eli/es/rd/2017/02/24/124)."
}


# path to UI dropdown
_drop_downs_pth = RESOLVER['copo_drop_downs']
DROP_DOWNS_SOURCE = dict(
    sample_type_options=os.path.join(_drop_downs_pth, 'sample_types.json'),
)
