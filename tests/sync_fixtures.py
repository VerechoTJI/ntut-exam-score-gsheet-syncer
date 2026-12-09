"""Synthetic configuration shared by score-sync regression tests."""


def score_config(*question_ids):
    return {'sections': [{'id': 'section', 'title': 'Section', 'maxScore': 100,
        'puzzles': [{'id': qid, 'title': qid, 'score': 10,
                     'subtasks': [{'score': 10, 'visible': [], 'hidden': []}]}
                    for qid in question_ids or ('Q1',)]}]}
