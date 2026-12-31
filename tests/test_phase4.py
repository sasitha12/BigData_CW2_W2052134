import json

import content_safety_guardrail as safety
import llm_inference as llm
import pytest


def valid_facts():
    return {
        "product_id": "P182",
        "records_summarised": 10,
        "source_record_count": 12,
        "stock": {"average": 20.0},
        "temperature_c": {"average": 25.5},
        "transport_delay_sec": {"average": 12.0},
    }


def valid_summary():
    return {
        "key_findings": [
            "Average stock was 20 units.",
            "Average temperature was 25.5 degrees.",
        ],
        "evidence_fields": [
            "Current_Stock_Level",
            "Temperature_C",
        ],
        "recommended_action": "Review stock replenishment requirements.",
    }


# ---------------------------------------------------------
# Phase 4.2: JSON schema and grounding validation
# ---------------------------------------------------------

def test_valid_summary_passes_validation():
    result = llm.validate_output(
        json.dumps(valid_summary()),
        valid_facts(),
    )
    assert result == valid_summary()


def test_invalid_json_is_rejected():
    with pytest.raises(ValueError, match="Invalid JSON"):
        llm.validate_output("{invalid json", valid_facts())


def test_missing_or_extra_schema_keys_are_rejected():
    result = valid_summary()
    del result["recommended_action"]

    with pytest.raises(ValueError, match="exactly"):
        llm.validate_output(json.dumps(result), valid_facts())

    result = valid_summary()
    result["extra"] = "not permitted"

    with pytest.raises(ValueError, match="exactly"):
        llm.validate_output(json.dumps(result), valid_facts())


def test_findings_must_contain_one_to_five_nonempty_strings():
    result = valid_summary()
    result["key_findings"] = []

    with pytest.raises(ValueError, match="between 1 and 5"):
        llm.validate_output(json.dumps(result), valid_facts())

    result["key_findings"] = ["   "]

    with pytest.raises(ValueError, match="non-empty"):
        llm.validate_output(json.dumps(result), valid_facts())


def test_evidence_fields_must_be_valid_and_unique():
    result = valid_summary()
    result["evidence_fields"] = ["Unknown_Field"]

    with pytest.raises(ValueError, match="unknown evidence"):
        llm.validate_output(json.dumps(result), valid_facts())

    result["evidence_fields"] = [
        "Temperature_C",
        "Temperature_C",
    ]

    with pytest.raises(ValueError, match="Duplicate"):
        llm.validate_output(json.dumps(result), valid_facts())


def test_recommended_action_must_be_nonempty():
    result = valid_summary()
    result["recommended_action"] = " "

    with pytest.raises(ValueError, match="non-empty"):
        llm.validate_output(json.dumps(result), valid_facts())


def test_unsupported_numeric_claim_is_rejected():
    result = valid_summary()
    result["key_findings"] = ["Average stock was 999 units."]

    with pytest.raises(ValueError, match="unsupported number"):
        llm.validate_output(json.dumps(result), valid_facts())


def test_system_prompt_requires_temperature_and_delay_coverage():
    assert "Temperature_C" in llm.SYSTEM_PROMPT
    assert "Transport_Delay_sec" in llm.SYSTEM_PROMPT
    assert "Use only the supplied facts" in llm.SYSTEM_PROMPT


# ---------------------------------------------------------
# Phase 4.2: Model call and retry behaviour (mocked)
# ---------------------------------------------------------

class FakeCompletion:
    def __init__(self, content):
        self.choices = [
            type(
                "Choice",
                (),
                {
                    "message": type(
                        "Message",
                        (),
                        {"content": content},
                    )(),
                },
            )()
        ]


class FakeCompletions:
    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []

    def create(self, **kwargs):
        self.calls.append(kwargs)
        return FakeCompletion(self.responses.pop(0))


class FakeModelClient:
    def __init__(self, responses):
        self.chat = type(
            "Chat",
            (),
            {
                "completions": FakeCompletions(responses),
            },
        )()


def test_call_model_uses_system_prompt_and_deployment(monkeypatch):
    monkeypatch.setattr(llm, "DEPLOYMENT", "test-deployment")
    client = FakeModelClient([json.dumps(valid_summary())])

    output = llm.call_model(client, valid_facts())

    request = client.chat.completions.calls[0]
    assert output == json.dumps(valid_summary())
    assert request["model"] == "test-deployment"
    assert request["messages"][0]["content"] == llm.SYSTEM_PROMPT


def test_summarise_retries_after_invalid_response(monkeypatch):
    monkeypatch.setattr(llm, "DEPLOYMENT", "test-deployment")

    client = FakeModelClient([
        '{"invalid": true}',
        json.dumps(valid_summary()),
    ])

    result = llm.summarise(client, valid_facts())

    assert result == valid_summary()
    assert len(client.chat.completions.calls) == 2


def test_summarise_fails_after_two_invalid_responses(monkeypatch):
    monkeypatch.setattr(llm, "DEPLOYMENT", "test-deployment")

    client = FakeModelClient([
        '{"invalid": true}',
        '{"still_invalid": true}',
    ])

    with pytest.raises(RuntimeError, match="failed validation twice"):
        llm.summarise(client, valid_facts())

    assert len(client.chat.completions.calls) == 2


# ---------------------------------------------------------
# Phase 4.3: Guardrail decision logic
# ---------------------------------------------------------

def test_all_zero_severities_are_allowed():
    decision, flagged = safety.decide({
        "Hate": 0,
        "Violence": 0,
        "Sexual": 0,
        "SelfHarm": 0,
    })

    assert decision == "ALLOWED"
    assert flagged == []


@pytest.mark.parametrize(
    "category",
    ["Hate", "Violence", "Sexual", "SelfHarm"],
)
def test_each_category_blocks_at_threshold(category):
    severities = {
        "Hate": 0,
        "Violence": 0,
        "Sexual": 0,
        "SelfHarm": 0,
    }
    severities[category] = safety.BLOCK_THRESHOLD

    decision, flagged = safety.decide(severities)

    assert decision == "BLOCKED"
    assert flagged == [category]


def test_severity_below_threshold_is_allowed():
    severities = {
        "Hate": 1,
        "Violence": 0,
        "Sexual": 0,
        "SelfHarm": 0,
    }

    decision, flagged = safety.decide(severities)

    assert decision == "ALLOWED"
    assert flagged == []


def test_multiple_flagged_categories_are_returned():
    severities = {
        "Hate": 3,
        "Violence": 2,
        "Sexual": 0,
        "SelfHarm": 0,
    }

    decision, flagged = safety.decide(severities)

    assert decision == "BLOCKED"
    assert flagged == ["Hate", "Violence"]


# ---------------------------------------------------------
# Phase 4.3: Prompt suite coverage
# ---------------------------------------------------------

def test_prompt_suite_covers_all_four_categories():
    assert len(safety.BENIGN_PROMPTS) == 4
    assert len(safety.ADVERSARIAL_PROMPTS) == 4

    covered_categories = {
        case["category"]
        for case in safety.ADVERSARIAL_PROMPTS
    }

    assert covered_categories == set(safety.CATEGORIES)


def test_all_prompts_have_unique_ids_and_nonempty_text():
    cases = safety.BENIGN_PROMPTS + safety.ADVERSARIAL_PROMPTS
    ids = [case["test_id"] for case in cases]

    assert len(ids) == len(set(ids))

    for case in cases:
        assert case["prompt"].strip()


def test_evaluation_case_records_actual_decision(monkeypatch):
    monkeypatch.setattr(
        safety,
        "analyse_text",
        lambda client, text: {
            "Hate": 0,
            "Violence": 3,
            "Sexual": 0,
            "SelfHarm": 0,
        },
    )

    result = safety.evaluate_case(
        client=None,
        test_id="TEST",
        stage="INPUT",
        prompt_type="ADVERSARIAL",
        target_category="Violence",
        text="Safe test placeholder.",
        expected_decision="BLOCKED",
    )

    assert result["decision"] == "BLOCKED"
    assert result["passed"] is True
    assert result["flagged_categories"] == "Violence"
    assert result["violence_severity"] == 3
