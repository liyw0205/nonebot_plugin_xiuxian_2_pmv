from scripts.collect_test_inventory import execution_result


def test_execution_inventory_rejects_collected_node_without_outcome():
    expected = ["tests/test_sample.py::test_one", "tests/test_sample.py::test_two[large]"]

    code, missing = execution_result(0, expected, {expected[0]: "passed"})

    assert code == 2
    assert missing == [expected[1]]


def test_execution_inventory_preserves_failure_exit_code_and_reports_all_nodes():
    expected = ["tests/test_sample.py::test_one", "tests/test_sample.py::test_two[large]"]

    code, missing = execution_result(1, expected, {expected[0]: "failed", expected[1]: "passed"})

    assert code == 1
    assert missing == []
