import json
from base64 import b64encode
from datetime import date, time

from bson import ObjectId

from common.utils.logger import logger


def _with_string_keys(value):
    # JSON keys must be strings and `json` raises an error for keys
    # like `ObjectId` before `JsonEncoder.default` can convert them
    if isinstance(value, dict):
        return {_to_string_key(k): _with_string_keys(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_with_string_keys(v) for v in value]
    return value


def _to_string_key(key):
    if isinstance(key, str):
        return key
    return 'null' if key is None else repr(key)


class JsonEncoder(json.JSONEncoder):
    '''Encodes the values that returns in JSON responses:
    `JsonResponse(data, encoder=JsonEncoder)`

    The output is the same as that of 
    `jsonpickle.encode(data, unpicklable=False)`, which it replaced, 
    for dates, times, `ObjectId`, bytes and sets.
    '''

    def encode(self, o):
        return super().encode(_with_string_keys(o))

    def default(self, o):
        if isinstance(o, (date, time)):  # `datetime` is a `date`
            return o.isoformat() if o == o else None  # `pd.NaT` is not equal to itself
        if isinstance(o, ObjectId):
            return self._encode_bytes(o.binary)
        if isinstance(o, bytes):
            return self._encode_bytes(o)
        if isinstance(o, (set, frozenset)):
            return _with_string_keys(list(o))

        # One value that cannot be encoded should not stop the whole response
        logger.error(f'Could not encode a value of type {type(o)} as JSON')
        return None

    @staticmethod
    def _encode_bytes(value):
        return {'py/b64': b64encode(value).decode()}
