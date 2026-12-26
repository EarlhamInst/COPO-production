# Settings for the project's environment, services (like Postgres,
# MongoDB, Redis, object stores), repositories
# (like ENA, Zenodo), manifests and schemas

from pymongo import MongoClient
from common.utils.helpers import get_env
import sys
import os
from urllib.parse import urlsplit

from . import base

# -- Environment --

# This value determines whether the project is
# in development or production environment
DEV_ENVIRONMENT_TYPES = ('test', 'local', 'demo', 'dev')
ENVIRONMENT_TYPE = get_env('ENVIRONMENT_TYPE')
if ENVIRONMENT_TYPE == '':
    sys.exit(
        (
            'ENVIRONMENT_TYPE environment variable not set. '
            "Value should be either 'prod' or one of {}'.format(DEV_ENVIRONMENT_TYPES)"
        )
    )

# The Playwright test container reaches this service over the Docker Compose
# network via the 'copo-web' alias (hyphen, not the 'copo_web' service/container
# name — Django's Host-header parser rejects underscores outright, per RFC
# 1034/1035, regardless of ALLOWED_HOSTS). Allowed only outside production,
# same allowlist create_test_user.py uses for its own guard.
if ENVIRONMENT_TYPE in DEV_ENVIRONMENT_TYPES:
    base.ALLOWED_HOSTS.append('copo-web')

# Local, demo and dev instances of COPO are regarded as test environments
IS_TEST_ENVIRONMENT = ENVIRONMENT_TYPE in DEV_ENVIRONMENT_TYPES

# Number of days to retain records of test submissions in MongoDB database.
# The `RECORD_RETENTION_DAYS` environment variable is set as `1` if it is
# not set and can be set to 'never' to keep the records.
# It is never used on the production environment where it is `None` so
# that nothing is deleted.
RECORD_RETENTION_DAYS = None
if IS_TEST_ENVIRONMENT:
    _record_retention = get_env('RECORD_RETENTION_DAYS') or '1'
    RECORD_RETENTION_DAYS = (
        None if _record_retention.lower() == 'never' else int(_record_retention)
    )


# -- Services --

# Postgres
DATABASES = {
    'default': {
        'ENGINE': 'django.db.backends.postgresql_psycopg2',
        'NAME': get_env('POSTGRES_DB'),
        'USER': get_env('POSTGRES_USER'),
        'PASSWORD': get_env('POSTGRES_PASSWORD'),
        'HOST': get_env('POSTGRES_SERVICE'),
        'PORT': get_env('POSTGRES_PORT'),
    }
}

# MongoDB
MONGO_DB = get_env('MONGO_DB')
MONGO_HOST = get_env('MONGO_HOST')
MONGO_USER = get_env('MONGO_USER')
MONGO_USER_PASSWORD = get_env('MONGO_USER_PASSWORD')
MONGO_PORT = int(get_env('MONGO_PORT'))
MONGO_MAX_POOL_SIZE = int(get_env('MONGO_MAX_POOL_SIZE'))
MONGO_DB_TEST = 'test_copo_mongo'

# Global database connection
MONGO_CLIENT = MongoClient(
    host=MONGO_HOST,
    username=MONGO_USER,
    password=MONGO_USER_PASSWORD,
    maxPoolSize=MONGO_MAX_POOL_SIZE,
)[MONGO_DB]

# MONGO_CLIENT.authenticate(MONGO_USER, MONGO_USER_PASSWORD, source='admin')

# Redis: sessions, Django Channels and cache
SESSION_ENGINE = 'redis_sessions.session'
SESSION_REDIS_HOST = get_env('REDIS_HOST')
SESSION_REDIS_PORT = int(get_env('REDIS_PORT'))

SESSION_REDIS = {
    'host': SESSION_REDIS_HOST,
    'port': SESSION_REDIS_PORT,
    'db': 0,
    #'password': 'password',
    'prefix': 'session',
    'socket_timeout': 1,
    'retry_on_timeout': False,
}

CHANNEL_LAYERS = {
    'default': {
        'BACKEND': 'channels_redis.core.RedisChannelLayer',
        'CONFIG': {
            # redis-py 8 defaults to a 5 seconds socket read timeout, matching channels-redis’s
            # 5 seconds BZPOPMIN block timeout. This causes reads to time out and WebSockets to
            # close with 1011. Disable the read timeout (redis-py 5 default) to avoid this.
            # Connection timeouts remain at 5 seconds.
            'hosts': [
                {
                    'host': SESSION_REDIS_HOST,
                    'port': SESSION_REDIS_PORT,
                    'socket_timeout': None,
                }
            ],
            'capacity': 1500,
            'expiry': 10,
        },
    },
}

CACHES = {
    'default': {
        'BACKEND': 'django.core.cache.backends.redis.RedisCache',
        'LOCATION': f'redis://{SESSION_REDIS_HOST}:{SESSION_REDIS_PORT}',
    }
}

# Object stores
SAMPLE_OBJECT_STORE = os.path.join(base.MEDIA_ROOT, 'object_store', 'samples.h5')
DATAFILE_OBJECT_STORE = os.path.join(base.MEDIA_ROOT, 'object_store', 'datafiles.h5')
SAMPLE_OBJECT_PREFIX = 'samples_'
DATAFILE_OBJECT_PREFIX = 'datafiles_'
# Number of days after which pending descriptions are deleted
DESCRIPTION_GRACE_PERIOD = 10

# ECS i.e. MinIO
ECS_ACCESS_KEY_ID = get_env('ECS_ACCESS_KEY_ID')
ECS_SECRET_KEY = get_env('ECS_SECRET_KEY')
ECS_ENDPOINT = get_env('ECS_ENDPOINT')


# -- Repositories --

# ENA

ENA_URL_HOSTNAME = get_env('ENA_URL_HOSTNAME') or 'www.ebi.ac.uk'

ENA_BROWSER_API_URL = {'xml': f'https://{ENA_URL_HOSTNAME}/ena/browser/api/xml'}

ENA_CHECKLISTS_XML_URL = f'https://{ENA_URL_HOSTNAME}/ena/submit/report/checklists/xml'

ENA_CHECKLIST_URL = [
    f'{ENA_CHECKLISTS_XML_URL}/ERT000002?type=sequence',
    f'{ENA_CHECKLISTS_XML_URL}/ERT000020?type=sequence',
    f'{ENA_CHECKLISTS_XML_URL}/*?type=sample',
]

BARCODING_CHECKLIST = ['ERT000002', 'ERT000020']

ENA_CHECKLIST_CONFIG = {
    'ERT000002': {'skip': ['STRAIN', 'LAB_HOST']},
    'ERT000020': {'skip': ['STRAIN', 'SPECVOUCH', 'VARIETY', 'IDBY']},
}


# Zenodo

ZENODO_RECORDS_URL = (get_env('ZENODOURL') or 'https://zenodo.org/api').rstrip(
    '/'
).removesuffix('/api') + '/records'


# Sapio (LIMS for EDP profiles)

SAPIO_API_URL = get_env('SAPIO_API_URL')
SAPIO_WEB_URL = f'{urlsplit(SAPIO_API_URL).scheme}://{urlsplit(SAPIO_API_URL).netloc}'
SAPIO_PROJECT_DEPARTMENT = 'Technical Genomics'

# Repositories

# Accession links based on a repository like ENA, Zenodo and Sapio
# Columns that end with 'field_suffix' are rendered in the UI as a link
# to 'url_template' with '{accession}' replaced by the accession
# NB: '{accession}' is escaped as '{{accession}}' within f-strings.
# It is exposed to JavaScript as 'REPOSITORY_ACCESSION_LINKS' via
# the 'custom_context_template.py' file.
# With 'link_column', the accession isn't shown in its own column. Instead,
# the 'link_column' column keeps showing its own value as a link to it.
REPOSITORY_ACCESSION_LINKS = {
    'ena': {
        'field_suffix': 'accession_ena',
        'url_template': f'https://{ENA_URL_HOSTNAME}/ena/browser/view/{{accession}}',
    },
    'sapio': {
        'field_suffix': 'accession_sapio',
        'url_template': f'{SAPIO_WEB_URL}/veloxClient/#dataType=Project;recordId={{accession}};view=dataRecord',
        # The Sapio record ID is shown as a link on the Project ID
        'link_column': 'study_id',
    },
    'zenodo': {
        'field_suffix': 'accession_zenodo',
        'url_template': f'{ZENODO_RECORDS_URL}/{{accession}}',
    },
}

# How repositories are named in column titles in data tables
# e.g. `status_ena` is shown as 'Status for ENA'
REPOSITORY_LABELS = {
    'ckan': 'CKAN',
    'ena': 'ENA',
    'sapio': 'Sapio',
    'zenodo': 'Zenodo',
}


# -- Manifests and schemas --

MANIFEST_VERSION = {
    'ASG': '2.5',
    'DTOL': '2.5',
    'DTOLENV': '2.4',
    'DTOL_EI': '2.4',
    'ERGA': '2.5.1',
    'DTOL_BARCODE': '',
    'COPO_SINGLE_CELL': '0.5',
    'COPO_IMAGE_REMBI': '0.1',
    'COPO_IMAGE_STX_FISH': '0.1',
    'COPO_READ': '0.2',
    'EI_EDP': '0.1',
}

# Schema spreadsheets and sample checklists are stored in this repository
COPO_SCHEMAS_REPOSITORY_URL = (
    'https://github.com/EarlhamInst/COPO-schemas/raw/refs/heads/main'
)

# To load a local file, use its relative path to the project root directory
# e.g. 'sample_checklist_dwc.xml'
COPO_SAMPLE_CHECKLIST_URL = [
    f'{COPO_SCHEMAS_REPOSITORY_URL}/samples/sample_checklist_dwc.xml',
    f'{COPO_SCHEMAS_REPOSITORY_URL}/samples/sample_checklist_faang.xml',
    f'{COPO_SCHEMAS_REPOSITORY_URL}/samples/sample_checklist_faang_mouse_brain.xml',
]


def _copo_schema(schema_name, path, **options):
    version = MANIFEST_VERSION[schema_name]
    return {
        'url': f'{COPO_SCHEMAS_REPOSITORY_URL}/{path}_v{version}.xlsx',
        'version': version,
        **options,
    }


# Schema spreadsheets loaded by `update_all_schemas()` are keyed by schema name.
# To load a local file instead, set `url` to its path
# e.g. {'url': f'singlecell_schema_main_v{MANIFEST_VERSION['COPO_SINGLE_CELL']}.xlsx', 'version': ...}
# Optional keys:
#   'api_manifest_type': the manifest `type` the API lists the schema's
#                        checklists under (default: the lowercased schema name)
#   'in_api': False keeps the schema out of the API manifest list
COPO_SCHEMA_URL = {
    'COPO_SINGLE_CELL': _copo_schema(
        'COPO_SINGLE_CELL',
        'single_cell/singlecell_schema_main',
        api_manifest_type='single_cell',
    ),
    'COPO_IMAGE_REMBI': _copo_schema(
        'COPO_IMAGE_REMBI',
        'images/rembi/rembi_image_schema_main',
        api_manifest_type='rembi_images',
    ),
    'COPO_IMAGE_STX_FISH': _copo_schema(
        'COPO_IMAGE_STX_FISH',
        'images/stx_fish/stx_fish_image_schema_main',
        api_manifest_type='stx_fish_images',
    ),
    'COPO_READ': _copo_schema(
        'COPO_READ', 'reads/reads_schema_main', api_manifest_type='copo_read'
    ),
    # EDP manifests are not listed by the API
    'EI_EDP': _copo_schema('EI_EDP', 'edp/edp_schema_main', in_api=False),
}

# Templates that a schema's blank manifests are built from, keyed by schema name
COPO_SCHEMA_TEMPLATE_URL = {
    'EI_EDP': _copo_schema('EI_EDP', 'edp/edp_schema_template'),
}

# URL prefix for the pages and endpoints shared by each
# spreadsheet schema in `COPO_SCHEMA_URL`
# e.g. '/copo/schemas/<component>/<profile_id>/'
SCHEMA_SUBMISSION_URL_PREFIX = 'copo/schemas/'


# -- Data files and housekeeping --

IMAGE_FILE_EXTENSIONS = ['.jpg', '.jpeg', '.png', '.gif', '.tiff', '.bmp']

# Number of days to retain local data file uploads before deleting them
LOCAL_UPLOAD_HOUSEKEEPING_DAYS = 3

# Number of hours to retain data files uploaded to repositories
# on local, demo, and dev instances of COPO
REPOSITORY_UPLOAD_RETENTION_HOURS = 24
