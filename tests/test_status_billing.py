"""An overdue invoice or a suspension on the dashboard's agent status (parity with Kraken's `start_blocked`).

GET /api/agent-status says what Start would answer, read only. The one painter turns it into words that stay true
while new trades are switched off, the key is expired or about to expire. Start and Stop are never changed by it.
"""
import pytest

from tests.fakes.fake_hl import venue  # noqa: F401  (pytest fixture)
from tests.test_account_access import (DUE, MAIN, OLD_KEY, REASONS, add_user, app, cipher, expected_block, head,  # noqa: F401
                                 row, seed_state)
from tests.test_dashboard_key import OFF, ON, RENDERERS, STATES, render, status  # noqa: F401


@pytest.mark.parametrize('due', DUE)
@pytest.mark.parametrize('reason', REASONS)
def test_status_says_what_start_would_answer_and_writes_nothing(app, cipher, reason, due):  # noqa: F811
    seed_state(app, reason, due)
    before = row(app)
    body = app.get('/api/agent-status', headers=head()).json()
    assert body['start_blocked'] == expected_block(reason, due)
    assert row(app) == before


def test_an_unconfigured_user_has_the_field(app):  # noqa: F811
    add_user(app)
    assert app.get('/api/agent-status', headers=head()).json()['start_blocked'] is None


@pytest.mark.parametrize('blocked', ['unpaid', 'suspended'])
@pytest.mark.parametrize('name', STATES)
def test_both_renderers_agree_and_the_buttons_never_change(status, name, blocked):  # noqa: F811
    state = STATES[name]
    plain = status('checkAgentStatus', **state)
    full, idle = (status(call, **dict(state, start_blocked=blocked)) for call in ('checkAgentStatus', 'displayAgentStatus'))
    assert full == idle
    assert (full['start'], full['stop']) == (plain['start'], plain['stop'])
    assert 'Following signals' not in full['banner'] and 'begin trading' not in full['details']
    if blocked == 'suspended':
        assert full['banner'] == '🔴 <strong>Account suspended</strong> - contact support'
        assert full['badge'] == '🔴 Suspended' and full['cls'] == 'agent-status status-error'
    elif not state['agent_configured']:
        assert full == plain                                    # setup comes first
    else:
        assert 'invoice is' in full['banner'] and 'overdue' in full['banner']
        assert 'contact support' in full['details']
        if state.get('expired'):
            assert full['banner'].startswith(plain['banner'])   # the expired key stays the headline
        # paying is promised to be enough only where nothing else stops new trades
        alone = state['agent_active'] and not (state.get('expired') or state.get('entries_open') is False or state.get('entries_blocked_by_expiry'))
        assert ('until it is paid' in full['banner']) is alone
        # a customer who pressed Stop before paying has to press Start again: said wherever the agent is off
        if not state.get('expired'):
            assert ('press Start after paying' in full['details']) is (not state['agent_active'])


@pytest.mark.parametrize('call', RENDERERS)
@pytest.mark.parametrize('state, banner', [
    (ON, '🟡 <strong>Started</strong> - your invoice is overdue, so no new trades until it is paid'),
    (OFF, '🟡 <strong>Ready</strong> - your invoice is overdue, so new trades are paused'),
    (dict(ON, entries_open=False), '🟡 <strong>Started</strong> - your invoice is overdue. New trades are also not open '
                                   'for your account yet.'),
])
def test_the_exact_words(status, call, state, banner):  # noqa: F811
    seen = status(call, **dict(state, start_blocked='unpaid'))
    assert seen['banner'] == banner and seen['badge'] == '🟡 Invoice overdue'


@pytest.mark.parametrize('blocked', [None, 'other'])
@pytest.mark.parametrize('name', STATES)
def test_any_other_answer_reads_as_before(status, name, blocked):  # noqa: F811
    state = STATES[name]
    assert status('checkAgentStatus', **dict(state, start_blocked=blocked)) == status('checkAgentStatus', **state)
