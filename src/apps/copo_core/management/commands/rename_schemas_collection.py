'''Rename the MongoDB `SingleCellSchemasCollection` collection to `SchemasCollection`.

The collection stores the schemas of every schema-based submission (e.g.
single-cell), not only single-cell's, so it was renamed in
`common/dal/collections.py`. Run this command once on each server so that the
schemas already loaded are kept. Without it, the collection is empty until the
`update_manifest_schemas` Celery task loads the schemas again.

If `SchemasCollection` already has schemas (e.g. the Celery task ran first),
the old collection is left alone unless `--drop-old` is given, since its
schemas would only be older copies of the same ones.

Usage:
    $ python manage.py rename_schemas_collection --dry-run   # Shows what would change
    $ python manage.py rename_schemas_collection
    $ python manage.py rename_schemas_collection --drop-old
'''

from django.conf import settings
from django.core.management import BaseCommand

from common.dal.collections import COMPONENT_COLLECTIONS

OLD_COLLECTION = 'SingleCellSchemasCollection'


class Command(BaseCommand):
    help = 'Rename SingleCellSchemasCollection to SchemasCollection'

    def add_arguments(self, parser):
        parser.add_argument(
            '--dry-run',
            action='store_true',
            help='Show what would change without changing anything',
        )
        parser.add_argument(
            '--drop-old',
            action='store_true',
            help=f'Drop {OLD_COLLECTION} if the new collection already has schemas',
        )

    def handle(self, *args, **options):
        database = settings.MONGO_CLIENT
        new_collection = COMPONENT_COLLECTIONS['singlecellSchemas']
        names = database.list_collection_names()
        prefix = '[dry run] ' if options['dry_run'] else ''

        if OLD_COLLECTION not in names:
            self.stdout.write(f'{OLD_COLLECTION} does not exist so, there is nothing to rename.')
            return

        if new_collection in names and database[new_collection].estimated_document_count():
            if not options['drop_old']:
                self.stdout.write(
                    f'{new_collection} already has schemas so, {OLD_COLLECTION} was left '
                    'alone. Run again with --drop-old to drop it.'
                )
                return
            self.stdout.write(f'{prefix}Dropping {OLD_COLLECTION}')
            if not options['dry_run']:
                database[OLD_COLLECTION].drop()
            return

        self.stdout.write(f'{prefix}Renaming {OLD_COLLECTION} to {new_collection}')
        if not options['dry_run']:
            # `dropTarget` replaces the new collection if it exists but is empty
            database[OLD_COLLECTION].rename(new_collection, dropTarget=True)
