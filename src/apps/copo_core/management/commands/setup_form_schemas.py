'''
Sets up the forms in COPO's own pages, such as the profile and publication
forms.
'''


from django.core.management.base import BaseCommand

from common.dal.copo_base_da import DataSchemas
from common.dal.mongo_util import get_collection_ref
from common.schemas.utils.data_formats import DataFormats

Schemas = get_collection_ref("Schemas")


class Command(BaseCommand):
    help = 'Generate UI schemas'

    def handle(self, *args, **options):
        # generate ui schemas
        self.generate_ui_schemas()

        DataSchemas.refresh()

        self.stdout.write(self.style.SUCCESS('Successfully generated schemas'))

    def generate_ui_schemas(self):
        """
        function generates ui schemas
        :return:
        """
        # instantiate data schema
        # data_schema = DataSchemas("COPO")

        # generate core schemas
        temp_dict = DataFormats("COPO").generate_ui_template()

        # store schemas in DB
        if temp_dict["status"] == "success" and temp_dict["data"]:
            DataSchemas.add_ui_template('COPO', temp_dict["data"])

        return True
