"""Question IDs are opaque config keys, including Q-prefixed and numeric IDs."""
import json
from unittest.mock import Mock

import pytest

import main
from exam_config import normalize_rows, question_mapping
from question_errors import errored_questions
from utils import parse_puzzle_results


def config_with_ids(first, second):
    return {'sections': [{'id': 'section', 'title': 'Section', 'maxScore': 20,
        'puzzles': [
            {'id': qid, 'title': qid, 'score': 10,
             'subtasks': [{'score': 10, 'visible': [], 'hidden': []}]}
            for qid in (first, second)
        ]}]}


def result(status):
    return {'subtasks': [{'visible': [{'status': status}], 'hidden': []}],
            'specialRuleResults': []}


@pytest.mark.parametrize('serialized', [False, True])
def test_parser_preserves_actual_question_ids_and_payload_fields(serialized):
    payload = {'Q2': result('AC'), 'Q1': result('WA'),
               'Q999': {'status': 'SE', 'reason': 'worker unavailable'},
               '99': result('AC')}
    raw = json.dumps(payload) if serialized else payload
    assert parse_puzzle_results(raw) == payload


@pytest.mark.parametrize('first,second', [('Q2', 'Q1'), ('Q999', 'custom'), ('99', '1')])
@pytest.mark.parametrize('serialized', [False, True])
def test_config_maps_actual_ids_exactly_in_configuration_order(first, second, serialized):
    config = config_with_ids(first, second)
    passed, failed = result('AC'), result('WA')
    payload = {second: failed, first: passed}
    row = {'testId': 's1', 'score': 10, 'other': {'retained': True},
           'puzzleResults': json.dumps(payload) if serialized else payload}
    converted = normalize_rows([row], 'puzzleResults', config, question_mapping(config))
    assert converted == [{**row, 'puzzleResults': {'1': failed, '0': passed}}]
    assert row['puzzleResults'] == (json.dumps(payload) if serialized else payload)


@pytest.mark.parametrize('unknown', ['Q1', 'Q2', '0', '1', 'unknown'])
def test_config_rejects_keys_absent_from_actual_ids(unknown):
    config = config_with_ids('alpha', 'beta')
    with pytest.raises(ValueError):
        normalize_rows([{'puzzleResults': {unknown: result('AC')}}],
                       'puzzleResults', config, question_mapping(config))


@pytest.mark.parametrize('serialized', [False, True])
def test_config_rejects_arrays_without_actual_question_ids(serialized):
    config = config_with_ids('alpha', 'beta')
    payload = [result('AC'), result('WA')]
    with pytest.raises(ValueError):
        normalize_rows([{'puzzleResults': json.dumps(payload) if serialized else payload}],
                       'puzzleResults', config, question_mapping(config))


def test_system_error_detection_retains_the_actual_question_id():
    payload = {'Q999': {'status': 'SE', 'reason': 'worker unavailable'},
               'Q2': result('WA')}
    assert errored_questions(payload) == {'Q999': 'worker unavailable'}


def test_sync_preserves_errored_actual_id_cells_and_updates_correct_other_group(monkeypatch, capsys):
    config = config_with_ids('Q2', 'Q1')
    worksheet = Mock()
    worksheet.get_all_values.return_value = [
        ['學號', '1', '', '2', ''], ['', '1', '規則', '1', '規則'],
        ['s1', '1', '', '', ''],
    ]
    row = {'testId': 's1', 'puzzleResults': {
        'Q1': result('AC'),
        'Q2': {'status': 'SE', 'reason': 'worker unavailable'},
    }}
    monkeypatch.setattr(main, 'get_worksheet', lambda *args: worksheet)
    monkeypatch.setattr(main, 'fetch_scoreboard_rows', lambda: ([row], list(row)))

    assert main.sync_once(config=config) == 0
    worksheet.batch_update.assert_called_once_with([
        {'range': 'D3', 'values': [[1]]}, {'range': 'E3', 'values': [[1]]},
    ])
    output = capsys.readouterr().out
    assert 'Student s1, question Q2:' in output
    assert 'worker unavailable' in output


def test_sync_uses_exact_ids_for_passing_and_failing_question_columns(monkeypatch):
    config = config_with_ids('Q2', 'Q1')
    worksheet = Mock()
    worksheet.get_all_values.return_value = [
        ['學號', '1', '', '2', ''], ['', '1', '規則', '1', '規則'],
        ['s1', '', '', '1', '1'],
    ]
    failed = result('WA')
    failed['specialRuleResults'] = [{'passed': False}]
    row = {'testId': 's1', 'puzzleResults': {'Q1': failed, 'Q2': result('AC')}}
    monkeypatch.setattr(main, 'get_worksheet', lambda *args: worksheet)
    monkeypatch.setattr(main, 'fetch_scoreboard_rows', lambda: ([row], list(row)))

    assert main.sync_once(config=config) == 0
    worksheet.batch_update.assert_called_once_with([
        {'range': 'B3', 'values': [[1]]}, {'range': 'C3', 'values': [[1]]},
        {'range': 'D3', 'values': [['']]}, {'range': 'E3', 'values': [['']]},
    ])


def test_sync_requires_config_before_accessing_external_services(monkeypatch):
    get_sheet, fetch_scores = Mock(), Mock(return_value=([], []))
    monkeypatch.setattr(main, 'get_worksheet', get_sheet)
    monkeypatch.setattr(main, 'fetch_scoreboard_rows', fetch_scores)
    with pytest.raises(ValueError, match='[Cc]onfig'):
        main.sync_once()
    get_sheet.assert_not_called()
    fetch_scores.assert_not_called()


def test_cli_score_sync_requires_config(monkeypatch, capsys):
    sync = Mock(return_value=0)
    monkeypatch.setattr(main, 'sync_once', sync)
    assert main.cli([]) == 1
    sync.assert_not_called()
    assert 'config' in capsys.readouterr().out.lower()


@pytest.mark.parametrize('mode', ['--authorize-drive', '--backup-only'])
def test_non_score_modes_keep_working_without_config(monkeypatch, mode):
    credentials, backup, sync = Mock(), Mock(return_value=0), Mock()
    monkeypatch.setattr(main, 'user_credentials', credentials)
    monkeypatch.setattr(main, 'backup_once', backup)
    monkeypatch.setattr(main, 'sync_once', sync)
    args = [mode]
    if mode == '--backup-only':
        args += ['--backup-folder', 'folder', '--classroom', '1222', '--backup-interval', '0']
    assert main.cli(args) == 0
    sync.assert_not_called()
    if mode == '--authorize-drive':
        credentials.assert_called_once()
    else:
        backup.assert_called_once()


def test_positive_interval_dry_run_runs_once_without_sleep_or_sheet_writes(monkeypatch, tmp_path):
    config = config_with_ids('Q2', 'Q1')
    path = tmp_path / 'config.json'
    path.write_text(json.dumps(config), encoding='utf-8')
    worksheet = Mock()
    worksheet.get_all_values.return_value = [
        ['學號', '1', '', '2', ''], ['', '1', '規則', '1', '規則'],
        ['s1', '', '', '', ''],
    ]
    fetch = Mock(return_value=([{'testId': 's1', 'puzzleResults': {
        'Q2': result('AC'), 'Q1': result('WA')}}], ['testId', 'puzzleResults']))
    sleep = Mock(side_effect=AssertionError('dry-run must finish without sleeping'))
    monkeypatch.setenv('INTERVAL', '30')
    monkeypatch.setattr(main, 'get_worksheet', lambda *args: worksheet)
    monkeypatch.setattr(main, 'fetch_scoreboard_rows', fetch)
    monkeypatch.setattr(main.time, 'sleep', sleep)
    assert main.cli(['--config', str(path), '--dry-run']) == 0
    fetch.assert_called_once()
    sleep.assert_not_called()
    worksheet.batch_update.assert_not_called()


def test_explicit_question_map_and_dry_run_match_formal_cell_values(monkeypatch, tmp_path, capsys):
    config = config_with_ids('Q2', 'Q1')
    path = tmp_path / 'mapping.json'
    path.write_text(json.dumps({'Q2': 2, 'Q1': 1}), encoding='utf-8')
    failed = result('WA')
    failed['specialRuleResults'] = [{'passed': False}]
    row = {'testId': 's1', 'puzzleResults': {'Q2': failed, 'Q1': result('AC')}}
    worksheet = Mock()
    worksheet.get_all_values.return_value = [
        ['學號', '1', '', '2', ''], ['', '1', '規則', '1', '規則'],
        ['s1', '', '', '1', '1'],
    ]
    monkeypatch.setattr(main, 'get_worksheet', lambda *args: worksheet)
    monkeypatch.setattr(main, 'fetch_scoreboard_rows', lambda: ([row], list(row)))
    assert main.sync_once(dry_run=True, config=config, question_map=path) == 0
    worksheet.batch_update.assert_not_called()
    preview = capsys.readouterr().out
    assert main.sync_once(config=config, question_map=path) == 0
    expected = [
        {'range': 'B3', 'values': [[1]]}, {'range': 'C3', 'values': [[1]]},
        {'range': 'D3', 'values': [['']]}, {'range': 'E3', 'values': [['']]},
    ]
    worksheet.batch_update.assert_called_once_with(expected)
    for change in expected:
        assert f"Dry-run: would update {change['range']} to {change['values'][0][0]!r}" in preview


def test_periodic_sync_runs_until_interrupted(monkeypatch, tmp_path, capsys):
    config = config_with_ids('loop', 'array')
    path = tmp_path / 'config.json'
    path.write_text(json.dumps(config))
    monkeypatch.setenv('INTERVAL', '2')
    sync = Mock(return_value=0)
    monkeypatch.setattr(main, 'sync_once', sync)
    monkeypatch.setattr(main.time, 'sleep', Mock(side_effect=KeyboardInterrupt))
    assert main.cli(['--config', str(path)]) == 0
    sync.assert_called_once_with(dry_run=False, config=main.load_config(path))
    assert 'stopped by user' in capsys.readouterr().out


def test_backup_only_rejects_question_map_without_config(tmp_path, capsys):
    assert main.cli(['--backup-only', '--question-map', str(tmp_path / 'mapping.json')]) == 1
    assert '--question-map requires --config' in capsys.readouterr().out


@pytest.mark.parametrize('raw', ['broken-json', 42, None, 'null', '42', '[]'])
def test_invalid_raw_results_never_clear_existing_sheet_cells(monkeypatch, raw):
    config = config_with_ids('Q2', 'Q1')
    worksheet = Mock()
    worksheet.get_all_values.return_value = [
        ['學號', '1', '', '2', ''], ['', '1', '規則', '1', '規則'], ['s1', '1', '1', '1', '1']]
    row = {'testId': 's1', 'puzzleResults': raw}
    monkeypatch.setattr(main, 'get_worksheet', lambda *args: worksheet)
    monkeypatch.setattr(main, 'fetch_scoreboard_rows', lambda: ([row], list(row)))
    with pytest.raises(ValueError):
        main.sync_once(config=config)
    worksheet.batch_update.assert_not_called()


@pytest.mark.parametrize('status_field', ['status', 'statusCode'])
def test_case_status_fields_produce_identical_upload_values(monkeypatch, status_field):
    config = config_with_ids('Q2', 'Q1')
    worksheet = Mock()
    worksheet.get_all_values.return_value = [
        ['學號', '1', '', '2', ''], ['', '1', '規則', '1', '規則'], ['s1', '1', '1', '', '']]
    row = {'testId': 's1', 'puzzleResults': {
        'Q2': {'subtasks': [{'visible': [{status_field: 'AC'}], 'hidden': []}], 'specialRuleResults': []},
        'Q1': {'subtasks': [{'visible': [{status_field: 'AC'}], 'hidden': []}], 'specialRuleResults': []}}}
    monkeypatch.setattr(main, 'get_worksheet', lambda *args: worksheet)
    monkeypatch.setattr(main, 'fetch_scoreboard_rows', lambda: ([row], list(row)))
    assert main.sync_once(config=config) == 0
    worksheet.batch_update.assert_called_once_with([
        {'range': 'D3', 'values': [[1]]}, {'range': 'E3', 'values': [[1]]}])



def test_shared_student_backend_and_sheet_contract(monkeypatch):
    from pathlib import Path
    from workbook_plan import classroom_plan
    contract = json.loads((Path(__file__).parent / 'fixtures' / 'actual-question-ids.fixture.json').read_text(encoding='utf-8'))
    config = contract['config']
    sheet = Mock()
    sheet.get_all_values.return_value = [[str(v) for v in row] for row in classroom_plan(config, [{'student_id': 'synthetic-001'}])['rows']]
    row = {'testId': 'synthetic-001', **contract['submission']}
    monkeypatch.setattr(main, 'get_worksheet', lambda *args: sheet)
    monkeypatch.setattr(main, 'fetch_scoreboard_rows', lambda: ([row], list(row)))
    assert main.sync_once(config=config) == 0
    updates = sheet.batch_update.call_args.args[0]
    assert updates == [{'range': 'B3', 'values': [[contract['sheetValues'][0]]]}, {'range': 'E3', 'values': [[contract['sheetValues'][3]]]}]
    from mapping import build_sheet_mapping, build_values_for_row
    mapping, _, _, _, first, last = build_sheet_mapping(sheet)
    normalized = normalize_rows([row], 'puzzleResults', config, question_mapping(config))[0]
    assert build_values_for_row(normalized, 'puzzleResults', mapping, first, last) == contract['sheetValues']



def test_non_grade_columns_outside_upload_range_do_not_block_sync(monkeypatch, capsys):
    config = config_with_ids('Q2', 'Q1')
    worksheet = Mock()
    worksheet.get_all_values.return_value = [
        ['序號', '學號', '1', '', '2', '', '最後成績', '備註'],
        ['', '', '1', '規則', '1', '規則', '', ''],
        ['keep-number', 's1', '', '', '', '', '=SUM(C3:F3)', 'keep-note']]
    row = {'testId': 's1', 'puzzleResults': {'Q2': result('AC'), 'Q1': result('AC')}}
    monkeypatch.setattr(main, 'get_worksheet', lambda *args: worksheet)
    monkeypatch.setattr(main, 'fetch_scoreboard_rows', lambda: ([row], list(row)))
    assert main.sync_once(config=config, dry_run=True) == 0
    worksheet.batch_update.assert_not_called()
    preview = capsys.readouterr().out
    assert main.sync_once(config=config) == 0
    updates = [{'range': f'{col}3', 'values': [[1]]} for col in 'CDEF']
    worksheet.batch_update.assert_called_once_with(updates)
    assert all(f"Dry-run: would update {u['range']} to 1" in preview for u in updates)


def test_unknown_column_inside_grade_range_still_blocks_every_write(monkeypatch):
    config = config_with_ids('Q2', 'Q1')
    worksheet = Mock()
    worksheet.get_all_values.return_value = [
        ['學號', 'metadata', '1', '', '2', ''], ['', '', '1', '規則', '1', '規則'],
        ['s1', 'preserve', '', '', '', '']]
    row = {'testId': 's1', 'puzzleResults': {'Q2': result('AC'), 'Q1': result('AC')}}
    monkeypatch.setattr(main, 'get_worksheet', lambda *args: worksheet)
    monkeypatch.setattr(main, 'fetch_scoreboard_rows', lambda: ([row], list(row)))
    with pytest.raises(ValueError, match='layout'):
        main.sync_once(config=config)
    worksheet.batch_update.assert_not_called()



def test_missing_student_header_is_reported_before_generic_layout_error(monkeypatch, capsys):
    worksheet = Mock()
    worksheet.get_all_values.return_value = [
        ['renamed-header', '1', '', '2', ''], ['', '1', '規則', '1', '規則'], ['s1', '', '', '', '']]
    row = {'testId': 's1', 'puzzleResults': {'Q2': result('AC'), 'Q1': result('AC')}}
    monkeypatch.setattr(main, 'get_worksheet', lambda *args: worksheet)
    monkeypatch.setattr(main, 'fetch_scoreboard_rows', lambda: ([row], list(row)))
    assert main.sync_once(config=config_with_ids('Q2', 'Q1')) == 1
    assert 'could not find 學號 column' in capsys.readouterr().out
    worksheet.batch_update.assert_not_called()
