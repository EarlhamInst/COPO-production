'''Move schema-based submissions' data into the collections they are now stored in.

Run this command once on each server after deploying. It does two things:

1. Renames the `SingleCellSchemasCollection` collection to `SchemasCollection`.
   The collection stores the schemas of every schema-based submission (e.g.
   single-cell), not only single-cell's, so it was renamed in
   `common/dal/collections.py`. Without this, the collection is empty until
   the `update_manifest_schemas` Celery task loads the schemas again.

   If `SchemasCollection` already has schemas (e.g. the Celery task ran
   first), the old collection is left alone unless `--drop-old` is given,
   since its schemas would only be older copies of the same ones.

2. Moves the records of each schema that stores its records in its own
   collection (e.g. `COPO_READ` in `ReadCollection`, see
   `common/schemas/schema_handlers/registry.py`) out of
   `SingleCellCollection`, where every schema's records used to be stored.
   Each record is copied before it is deleted so, the command can be run
   again if it stops part way. A record that is already in the new
   collection is replaced by the one moved.

Usage:
    $ python manage.py migrate_schema_collections --dry-run   # Shows what would change
    $ python manage.py migrate_schema_collections
    $ python manage.py migrate_schema_collections --drop-old
'''

from django.conf import settings
from django.core.management import BaseCommand

from common.dal.collections import COMPONENT_COLLECTIONS
from common.schemas.schema_handlers.registry import (
    get_records_component,
    get_schemas_with_own_records_component,
)

OLD_SCHEMAS_COLLECTION = 'SingleCellSchemasCollection'


class Command(BaseCommand):
    help = (
        f'Rename {OLD_SCHEMAS_COLLECTION} to SchemasCollection and move each '
        "schema's records into its own collection"
    )

    def add_arguments(self, parser):
        parser.add_argument(
            '--dry-run',
            action='store_true',
            help='Show what would change without changing anything',
        )
        parser.add_argument(
            '--drop-old',
            action='store_true',
            help=f'Drop {OLD_SCHEMAS_COLLECTION} if the new collection already has schemas',
        )

    def handle(self, *args, **options):
        database = settings.MONGO_CLIENT
        self.prefix = '[dry run] ' if options['dry_run'] else ''
        self.rename_schemas_collection(database, options)
        self.move_records(database, options)

    # --- 1. Schemas collection ---
    def rename_schemas_collection(self, database, options):
        new_collection = COMPONENT_COLLECTIONS['singlecellSchemas']
        names = database.list_collection_names()

        if OLD_SCHEMAS_COLLECTION not in names:
            self.stdout.write(
                f'{OLD_SCHEMAS_COLLECTION} does not exist so, there is nothing to rename.'
            )
            return

        if new_collection in names and database[new_collection].estimated_document_count():
            if not options['drop_old']:
                self.stdout.write(
                    f'{new_collection} already has schemas so, {OLD_SCHEMAS_COLLECTION} '
                    'was left alone. Run again with --drop-old to drop it.'
                )
                return
            self.stdout.write(f'{self.prefix}Dropping {OLD_SCHEMAS_COLLECTION}')
            if not options['dry_run']:
                database[OLD_SCHEMAS_COLLECTION].drop()
            return

        self.stdout.write(
            f'{self.prefix}Renaming {OLD_SCHEMAS_COLLECTION} to {new_collection}'
        )
        if not options['dry_run']:
            # `dropTarget` replaces the new collection if it exists but is empty
            database[OLD_SCHEMAS_COLLECTION].rename(new_collection, dropTarget=True)

    # --- 2. Records ---
    def move_records(self, database, options):
        source_name = COMPONENT_COLLECTIONS[get_records_component()]
        source = database[source_name]
        for schema_name, component in get_schemas_with_own_records_component().items():
            target_name = COMPONENT_COLLECTIONS[component]
            target = database[target_name]
            moved_count = 0
            for record in source.find({'schema_name': schema_name}):
                if not options['dry_run']:
                    target.replace_one({'_id': record['_id']}, record, upsert=True)
                    source.delete_one({'_id': record['_id']})
                moved_count += 1
            self.stdout.write(
                f'{self.prefix}Moved {moved_count} {schema_name} record(s) '
                f'from {source_name} to {target_name}'
            )
