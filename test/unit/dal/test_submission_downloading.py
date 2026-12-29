'''Unit test for marking a submission as ready for its data files to be transferred.
The record must be one that the queue (get_submission_downloading) finds so, one that
does not have the `deleted` flag must not be used.

To execute this test, run: $ pytest test/unit/dal/test_submission_downloading.py
'''

from unittest import mock

from common.dal import submission_da


def test_the_marked_record_meets_the_queue_deleted_condition():
    handle = mock.Mock()
    handle.find_one.return_value = {'_id': 'sub1'}

    with mock.patch.object(
        submission_da.Submission, '__init__', return_value=None
    ), mock.patch.object(
        submission_da.Submission, 'get_collection_handle', return_value=handle
    ), mock.patch.object(
        submission_da, 'ThreadLocal'
    ), mock.patch.object(
        submission_da, 'cursor_to_list', return_value=[]
    ):
        dal = submission_da.Submission()
        dal.make_submission_downloading('profile1', 'study', 'STUDY001', 'ena')
        dal.get_submission_downloading()

    marked = handle.find_one.call_args.args[0]
    queued = handle.find.call_args.args[0]
    assert marked['deleted'] == queued['deleted']
