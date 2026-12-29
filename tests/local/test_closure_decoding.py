"""The closure_type rules, run against the city's exact wording.

assert_closure_decode_coverage only says how much text went unread. It cannot
say that a text was read wrongly, so each template the rules were written for
is pinned here with the verdict it should get, along with templates that are
left 'Undecodable' on purpose because they do not state an outcome.

The CASE is lifted out of the model file, rendered, and run on its own, for
both the dbt/ and local/ copies. No dbt build is needed.
"""

import re
from pathlib import Path

import pytest

duckdb = pytest.importorskip("duckdb")
jinja2 = pytest.importorskip("jinja2")

ROOT = Path(__file__).resolve().parents[2]
MODEL = "models/intermediate/int_service_requests_cleaned.sql"
FACT = "models/marts/fct_service_requests.sql"

HPD = "The Department of Housing Preservation and Development (HPD) "
DOT = "The Department of Transportation "
DEP = "The Department of Environmental Protection "

DECODED = [
    # HPD's December 2026 rewording.
    (HPD + "will try to notify the property owner about your service request. HPD may try to call "
     "you to find out if the condition was fixed. If you say it was fixed, HPD will close the "
     "request.", "Pending"),
    (HPD + "inspected the condition you reported and issued violation(s). This service request is "
     "closed. The owner has time to correct the violation(s).", "Enforcement Action"),
    (HPD + "didn't issue a violation. The outside temperature was 55 degrees or above during the "
     "inspection.", "No Violation Found"),
    (HPD + "contacted a tenant in the building who confirmed that the condition was fixed. This "
     "service request is closed.", "Resolved on Scene"),
    (HPD + "called the number you gave in your complaint. Someone at that number said the "
     "condition was fixed.", "Resolved on Scene"),
    (HPD + "couldn't get access to inspect the reported condition.  The inspector left you a card "
     "and HPD sent a letter to encourage you to call to schedule an inspection.", "Access Failed"),
    # The source sends this apostrophe as mis-encoded bytes in some rows.
    (HPD + "couldn\u00e2\u0080\u0099t get access to the room to do an inspection.", "Access Failed"),
    (HPD + "was unable to gain access to the apartment. This service request is closed.",
     "Access Failed"),
    ("The Department of Housing Preservation and Development was unable to access the room where "
     "the condition was reported.", "Access Failed"),
    ("The Department of Housing Preservation and Development contacted a tenant in the building "
     "and verified that the following conditions were corrected.", "Resolved on Scene"),
    ("The Department of Housing Preservation and Development inspected the condition. "
     "Violation(s) were issued.", "Enforcement Action"),
    # Other agencies.
    ("What happens next: DHS will send outreach workers to offer shelter and support to people "
     "staying on or near the site.", "Pending"),
    ("What happens next: DHS will keep sending outreach workers to offer shelter and support.",
     "Pending"),
    (DOT + "inspected the condition and opened a repair order. Repairs of this type are corrected "
     "within 14 days.", "Pending"),
    (DOT + "has completed the request or corrected the condition.", "Work Performed"),
    ("NYC Parks performed the work necessary to correct the condition.", "Work Performed"),
    (DEP + "inspected your complaint and cleaned the catch basin or inlet.", "Work Performed"),
    ("The vehicle you reported has been removed by the Department of Sanitation.",
     "Work Performed"),
    (DEP + "has investigated this complaint. Surcharge conditions have been confirmed and "
     "attributed to grease. Work was performed to relieve the blockage.", "Work Performed"),
    (DEP + "has investigated this complaint and has performed repair work.", "Work Performed"),
    (DEP + "investigated this complaint and resolved the leak.", "Work Performed"),
    ("The contractor has reported that the requested work has been completed.", "Work Performed"),
    ("The Department of Environmental Protection (DEP) sent the dog owner a warning letter.",
     "Work Performed"),
    ("The Department of Buildings investigated this complaint and issued a partial stop work "
     "order violation.", "Enforcement Action"),
    ("The Department of Sanitation (DSNY) inspected but didn't see a violation of their rules.",
     "No Violation Found"),
    (DOT + "inspected the condition and determined it was in compliance with their standards, not "
     "hazardous, or a valid permit exists.", "No Violation Found"),
    ("Upon inspection the reported condition was not found, and, therefore, no action was taken.",
     "No Condition Found"),
    ("The City inspected the property for cleaning, but no graffiti was found.",
     "No Condition Found"),
    ("The Department of Health and Mental Hygiene tried to inspect the property you reported but "
     "could not access the site.", "Access Failed"),
    ("The Department of Buildings determined that the conditions described in this complaint were "
     "addressed under another service request number.", "Duplicate"),
    ("No action was taken because NYC Parks determined that the issue is out of its jurisdiction.",
     "Referred Elsewhere"),
    (DOT + "has determined that this issue is not within its jurisdiction.", "Referred Elsewhere"),
    ("Based on the information you provided, the Department of Homeless Services has referred "
     "this request to the New York City Police Department.", "Referred Elsewhere"),
    (DEP + "inspected your complaint and referred it to the Department of Transportation for "
     "further action.", "Referred Elsewhere"),
]

# Text that states no outcome, or one that fits no category. Guessing here would
# put a wrong verdict into the action rate, which is worse than a counted miss.
LEFT_UNDECODABLE = [
    HPD + "attempted to conduct an inspection but couldn't confirm the status of the condition by "
    "phone or inspection.",
    # Cancelled by the person who complained, not an inspection HPD cancelled.
    DEP + "closed or canceled this complaint at the complainant's request.",
    HPD + "inspected the condition you reported. The condition still exists. Since there is "
    "already an open violation for the condition, a new violation was not issued.",
    "Service Request status for this request is available on the Department of Transportation's "
    "website. Please click the \"Learn More\" link below.",
    "The Police Department reviewed your complaint and provided additional information below.",
    DEP + "researched this complaint and determined that it could be closed.",
    DEP + "has investigated this complaint and a leak, not a city issue, has been resolved by "
    "homeowner.",
]


# "No violations were issued" contains "violations were issued", so until it was
# fixed the enforcement rule claimed it.
NO_VIOLATION_ISSUED = [
    HPD + "conducted an inspection of this complaint. The condition observed did not violate the "
    "housing laws enforced by HPD, so no violations were issued. This service request is closed.",
    "The Department of Housing Preservation and Development inspected the following conditions. "
    "No violations were issued. The complaint has been closed.",
    "HPD responded to a complaint of no heat or hot water. Heat was not required at the time of "
    "the inspection because the outside temperature was above 55\u00b0 F; by law, violations can "
    "only be issued if the outside temperature is below 55 degrees. No violations were issued.",
    HPD + "inspected the condition you reported. No violations were issued.  This service request "
    "is closed.",
    "The Department of Health and Mental Hygiene has investigated the complaint and no violations "
    "were issued.",
    "DOHMH investigated the complaint.  A Notice of Violation was not issued.  An advisory was "
    "provided for the management.",
    # Not seen in the data yet: the singular forms of the same sentence.
    HPD + "inspected the condition you reported. No violation was issued.",
    HPD + "inspected the condition you reported. No violation(s) were issued.",
]

# HPD never got into the rooms, so "no violations were issued" is not a finding.
# The source sends both spacings.
ROOMS_NOT_ACCESSED = [
    "The Department of Housing Preservation and Development was unable to access the rooms where "
    "the following  conditions were reported. No violations were issued. The complaint has been "
    "closed.",
    "The Department of Housing Preservation and Development was unable to access the rooms where "
    "the following conditions were reported. No violations were issued. The complaint has been "
    "closed.",
]

# A negative and a violation in one text: neither word may decide it alone.
VIOLATION_AND_NEGATIVE = [
    (HPD + "couldn't enter your apartment to do an inspection. However, a heat or hot water "
     "violation was issued for the building on the same day.", "Enforcement Action"),
    ("The New York City Police Department responded to the complaint and their investigation "
     "determined that no criminal violation existed. The condition was corrected without the need "
     "to issue a summons or effect an arrest.", "Resolved on Scene"),
    (DEP + "investigated this complaint. No violation was found or issued.", "No Violation Found"),
    # A violation was found and only the notice was withheld: not enforcement,
    # and not "no violation" either.
    ("The Department of Health and Mental Hygiene has investigated the complaint and there were "
     "minor violation of rules and regulations. A Notice Of Violation was not issued and a "
     "Reinspection is not required.", "Undecodable"),
    # Not seen in the data: one text that reports both outcomes.
    ("No violations were issued for the first condition. Violations were issued for the second.",
     "Enforcement Action"),
    ("No violation was issued for the first condition. A violation was issued for the second.",
     "Enforcement Action"),
]

CANCELLED = (
    HPD + "attempted to inspect this complaint but cancelled the inspection. For more information "
    "about why the inspection could not be completed, contact HPD\u00e2\u0080\u0099s Tenant "
    "Information Messaging Service at (212) 863-4951. This service request is closed. If the "
    "condition still exists, please file a new complaint."
)


def _case(sql, column):
    """The CASE expression that produces `column`."""
    return re.search(rf"\bcase\b(?:(?!\bcase\b).)*?\bend\b(?=\s+as {column}\b)", sql,
                     re.DOTALL).group(0)


def _closure_case(side):
    sql = (ROOT / side / MODEL).read_text()
    # The model's own {% set %} block, so the CASE renders as dbt renders it.
    sets = "".join(re.findall(r"\{%-? set .*?endset -?%\}", sql, re.DOTALL))
    return jinja2.Template(sets + _case(sql, "closure_type")).render()


def _decode(side, text):
    return duckdb.connect().execute(
        f"select {_closure_case(side)} from (select ?::varchar as resolution_description)", [text]
    ).fetchone()[0]


@pytest.mark.parametrize("side", ["dbt", "local"])
def test_city_wording_gets_the_right_verdict(side):
    wrong = [(text, expected, got) for text, expected in DECODED
             if (got := _decode(side, text)) != expected]
    assert not wrong, f"{side}: (text, expected, got) {wrong}"


@pytest.mark.parametrize("side", ["dbt", "local"])
def test_text_without_a_clear_outcome_stays_undecodable(side):
    guessed = [(text, got) for text in LEFT_UNDECODABLE
               if (got := _decode(side, text)) != "Undecodable"]
    assert not guessed, f"{side}: (text, got) {guessed}"


@pytest.mark.parametrize("side", ["dbt", "local"])
def test_no_violation_issued_is_not_enforcement(side):
    wrong = [(text, got) for text in NO_VIOLATION_ISSUED
             if (got := _decode(side, text)) != "No Violation Found"]
    assert not wrong, f"{side}: (text, got) {wrong}"


@pytest.mark.parametrize("side", ["dbt", "local"])
def test_text_with_a_violation_and_a_negative_is_read_as_a_whole(side):
    wrong = [(text, expected, got) for text, expected in VIOLATION_AND_NEGATIVE
             if (got := _decode(side, text)) != expected]
    assert not wrong, f"{side}: (text, expected, got) {wrong}"


@pytest.mark.parametrize("side", ["dbt", "local"])
def test_cancelled_inspection_has_its_own_type_and_is_not_an_action(side):
    assert _decode(side, CANCELLED) == "Inspection Cancelled"

    is_actioned = _case((ROOT / side / FACT).read_text(), "is_actioned")
    actioned = {
        closure_type: duckdb.connect().execute(
            f"select {is_actioned} from (select ?::varchar as closure_type) r", [closure_type]
        ).fetchone()[0]
        for closure_type in ("Inspection Cancelled", "Enforcement Action")
    }
    assert actioned == {"Inspection Cancelled": False, "Enforcement Action": True}


@pytest.mark.parametrize("side", ["dbt", "local"])
def test_rooms_not_accessed_is_access_failed_like_the_single_room_text(side):
    assert [_decode(side, text) for text in ROOMS_NOT_ACCESSED] == ["Access Failed"] * 2
