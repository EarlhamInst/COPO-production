'''Move data into the MongoDB collections it is now stored in.

Run this command once on each server after deploying. It does three things:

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

3. Moves the records of each collection in `RENAMED_COLLECTIONS` into the
   collection its component is now stored in (see `COMPONENT_COLLECTIONS`),
   e.g. tagged sequences from `TagSequenceCollection` to `BarcodeCollection`.
   The new collection may already have records, so the old one cannot simply
   be renamed: each record is copied, replacing one with the same `_id`, and
   the old collection is dropped only once every record is in the new one.
   The command can be run again if it stops part way.

Usage:
    $ python manage.py migrate_collections --dry-run   # Shows what would change
    $ python manage.py migrate_collections
    $ python manage.py migrate_collections --drop-old
'''

from django.conf import settings
from django.core.management import BaseCommand

from common.dal.collections import COMPONENT_COLLECTIONS
from common.schemas.schema_handlers.registry import (
    get_records_component,
    get_schemas_with_own_records_component,
)

OLD_SCHEMAS_COLLECTION = 'SingleCellSchemasCollection'

# Old collection name
RENAMED_COLLECTIONS = {
    'SeqAnnotationCollection': 'seqannotation',
    'TagSequenceCollection': 'taggedseq',
}


class Command(BaseCommand):
    help = (
        f'Rename {OLD_SCHEMAS_COLLECTION} to SchemasCollection, move each '
        "schema's records into its own collection and move the records of "
        'renamed collections into their new collections'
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
        self.move_renamed_collections(database, options)

    # -- 1. Schemas collection --
    def rename_schemas_collection(self, database, options):
        new_collection = COMPONENT_COLLECTIONS['schemas']
        names = database.list_collection_names()

        if OLD_SCHEMAS_COLLECTION not in names:
            self.stdout.write(
                f'{OLD_SCHEMAS_COLLECTION} does not exist so, there is nothing to rename.'
            )
            return

        if (
            new_collection in names
            and database[new_collection].estimated_document_count()
        ):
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

    # -- 2. Records --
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

    # -- 3. Renamed collections --
    def move_renamed_collections(self, database, options):
        names = database.list_collection_names()
        for old_name, component in RENAMED_COLLECTIONS.items():
            new_name = COMPONENT_COLLECTIONS[component]
            if old_name not in names:
                self.stdout.write(
                    f'{old_name} does not exist so, there is nothing to move.'
                )
                continue

            old, new = database[old_name], database[new_name]
            ids = []
            for record in old.find({}):
                if not options['dry_run']:
                    new.replace_one({'_id': record['_id']}, record, upsert=True)
                ids.append(record['_id'])
            self.stdout.write(
                f'{self.prefix}Copied {len(ids)} record(s) from {old_name} to {new_name}'
            )

            if options['dry_run']:
                self.stdout.write(f'{self.prefix}Dropping {old_name}')
                continue
            copied = new.count_documents({'_id': {'$in': ids}}) if ids else 0
            if copied != len(ids):
                self.stderr.write(
                    f'Only {copied} of {len(ids)} record(s) from {old_name} are in '
                    f'{new_name} so, {old_name} was not dropped. Run the command again.'
                )
                continue
            self.stdout.write(f'Dropping {old_name}')
            old.drop()
