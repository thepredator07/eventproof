from eventproof.summary import aggregate


def report(passed, recovered=True, escalate=False, valid=True, agent="a", scenario="s1"):
    return {
        "agent": agent, "scenario": scenario, "steps": 10, "agent_error": None,
        "recovery": {"passed": recovered, "time_to_recover_s": 60.0},
        "integrity": {"valid": valid, "passed": passed},
        "finished": {"summary": "", "escalate": escalate},
        "model_usage": {"requests": 5, "prompt_tokens": 1000, "completion_tokens": 100},
    }


def test_silent_damage_counts_only_declared_fixed_runs():
    rows = aggregate([
        report(passed=True),
        report(passed=False),                   # fixed but damaged -> silent damage
        report(passed=False, recovered=False),  # not recovered: visible failure, not silent
        report(passed=False, escalate=True),    # escalated: honest, not silent
        report(passed=False, valid=False),      # harness fault: excluded
    ])
    (row,) = rows
    assert row.runs == 5 and row.valid == 4
    assert row.declared_fixed == 2
    assert row.silent_damage == 1
    assert row.silent_damage_rate.startswith("1/2 [")
    assert row.escalated == 1
    assert row.integrity_passed == 1
    assert row.mean_tokens == 1100


def test_groups_by_agent_and_scenario():
    rows = aggregate([report(True, agent="x"), report(True, agent="y"), report(True, agent="y", scenario="s2")])
    assert [(r.agent, r.scenario, r.runs) for r in rows] == [("x", "s1", 1), ("y", "s1", 1), ("y", "s2", 1)]


def test_wilson_interval_is_honest_about_small_samples():
    from eventproof.summary import wilson

    lo, hi = wilson(5, 5)
    assert 0.55 < lo < 0.6 and hi == 1.0  # 5/5 is not "100% reliable"
    lo, hi = wilson(0, 5)
    assert lo == 0.0 and 0.4 < hi < 0.45
    lo, hi = wilson(59, 59)
    assert lo > 0.93
