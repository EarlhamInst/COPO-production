from django.conf import settings


def get_collection_ref(collection_name):
    return settings.MONGO_CLIENT[collection_name]


def cursor_to_list(cursor):
    records = []
    for r in cursor:
        records.append(r)
    return records


def cursor_to_list_no_ids(cursor):
    '''
    return list with ids remove e.g.
    [
        {
            "_id": "0233b5ba-9133-4e54-856e-089194ec6b26"
        },
        {
            "_id": "bbed622a-3771-41f5-b8b8-217ff3bd9b5e"
        }
    ]
    becomes
    [
        "0233b5ba-9133-4e54-856e-089194ec6b26",
        "bbed622a-3771-41f5-b8b8-217ff3bd9b5e"
    ]
    '''
    records = []
    for r in cursor:
        records.append(r["_id"])
    return records


def cursor_to_list_str(cursor, use_underscore_in_id=True):
    # method to return pymongo cursor into standard python list
    # with ids as strings rather than ObjectIds
    records = cursor_to_list(cursor)
    for r in records:
        if use_underscore_in_id:
            r["_id"] = str(r["_id"])
        else:
            r["id"] = str(r["_id"])
            r.pop("_id")
    return records


def cursor_to_list_str2(cursor, use_underscore_in_id=True):
    # method to return pymongo cursor into standard python list
    # with IDs as strings instead than ObjectIds
    # and datetimes as string datetime instead of datetime objects
    records = cursor_to_list(cursor)
    for r in records:
        if use_underscore_in_id:
            r["_id"] = str(r["_id"])
        else:
            r["id"] = str(r["_id"])
            r.pop("_id")

        r["date_created"] = r['date_created'].strftime('%a, %d %b %Y %H:%M')
        r["date_modified"] = r['date_modified'].strftime('%a, %d %b %Y %H:%M')
    return records
