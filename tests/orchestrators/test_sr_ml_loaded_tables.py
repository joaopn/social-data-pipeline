"""Tests for the classifier tables sr_ml checks against its state before loading."""

import sys
from types import SimpleNamespace
from unittest.mock import MagicMock

# mysql-connector-python is not in test deps — stub it before importing the orchestrator
sys.modules.setdefault('mysql', MagicMock())
sys.modules.setdefault('mysql.connector', MagicMock())

from social_data_pipeline.orchestrators.sr_ml import loaded_classifier_tables


def test_each_classifiers_ids_count_for_its_own_table():
    # Bug class: ids of one classifier counted for another whose name starts the same, or for a data type outside its scope.
    states = {
        'comments': SimpleNamespace(state_file='/s/reddit_sr_ml_comments.json',
                                    state={'processed': ['tox/RC_2024-01_tox', 'tox/RC_2024-02_tox', 'toxic/RC_2024-01_toxic']}),
        'submissions': SimpleNamespace(state_file='/s/reddit_sr_ml_submissions.json',
                                       state={'processed': ['tox/RS_2024-01_tox']}),
    }
    runs = [
        {'name': 'tox', 'suffix': '_tox', 'data_types': ['comments']},
        {'name': 'toxic', 'suffix': '_toxic', 'data_types': None},
        {'name': 'lingua', 'suffix': '_lingua', 'data_types': None},
    ]
    assert loaded_classifier_tables(runs, ['comments', 'submissions'], states) == {
        'comments_tox': ('/s/reddit_sr_ml_comments.json', 2),
        'comments_toxic': ('/s/reddit_sr_ml_comments.json', 1),
    }
