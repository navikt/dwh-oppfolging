from dwh_oppfolging.apis.brreg_api_v2 import BrregUnitAPI as api
from dwh_oppfolging.apis.brreg_api_v2 import string_to_naive_norwegian_datetime, UnitHasNoUpdatesError, UnitNotFoundError
from datetime import datetime
import json
import pytest


pytestmark = pytest.mark.network


def test_non_existing_unit():
    enhet_api = api('Enhet', datetime.now())
    with pytest.raises(UnitHasNoUpdatesError):
        # it looks for updates before the unit details
        enhet_api.get_unit_as_row("000000000")
    with pytest.raises(UnitNotFoundError):
        # so if we fake the updates it will fail to find unit details
        enhet_api.get_unit_as_row("000000000", True, False)


def test_get_existing_unit():
    enhet_api = api('Enhet', datetime.now())
    orgnr = "974652277"
    row = enhet_api.get_unit_as_row(orgnr)
    data = json.loads(row["data"])
    assert "NAV" in data["navn"], row
    assert data["registreringsdatoEnhetsregisteret"] == "1995-08-09"
