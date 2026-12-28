'''How the MIAPPE (plant phenotyping) schema differs from other schemas.

MIAPPE is the Minimum Information About a Plant Phenotyping Experiment.
'''

from common.dal.sample_da import Sample
from common.utils.helpers import get_not_deleted_flag
from src.apps.copo_schema_submission.utils.default_schema_classes import (
    DefaultSchemaHandler,
)


class MiappeSchemaHandler(DefaultSchemaHandler):
    def _parse_schemas(self, schema_name, xls):
        # Phenotyping studies are only submitted to Zenodo. The schema's
        # `components` worksheet also lists ENA for a study, which
        # would show buttons to submit it there
        schema_definition = super()._parse_schemas(schema_name, xls)
        for component in schema_definition['components'].values():
            component.pop('repository_ena', None)
        return schema_definition

    def get_profile_dropdown_options(self, component_name, term_name, profile_id):
        # Each data file is linked to an observation unit
        # i.e. one of the profile's submitted samples
        if (component_name, term_name) != ('data_file', 'dataFileKey'):
            return []
        if not profile_id:
            return []

        samples = Sample().execute_query(
            {
                'profile_id': profile_id,
                'deleted': get_not_deleted_flag(),
                'biosampleAccession': {'$exists': True},
            }
        )
        names = {sample.get('obsUnitId') or sample.get('name') for sample in samples}
        return sorted(name for name in names if name)
