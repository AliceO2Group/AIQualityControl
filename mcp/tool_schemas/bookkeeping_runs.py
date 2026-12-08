"""
Input types of the `bookkeeping_runs_list` tool (mcp_sever.py), hand-written from Bookkeeping's own
filter rules (RunFilterDto.js in the @aliceo2/bookkeeping npm package) and filter_values.json.

FastMCP turns the tool function's typed parameters into the input schema the model sees (once, at
startup) and checks every call against them before the function runs. So a wrong filter name, a
value outside an allowed list or a wrong shape is rejected with a message naming the field.

Hand-written, so update it when Bookkeeping changes: new values in filter_values.json (after
sync_filter_values.py) are NOT picked up automatically here.
"""

import difflib
from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator


def _compact_schema(schema: dict[str, Any]) -> None:
    """Shorten what Pydantic writes for each optional field.

    Pydantic shows `x: str | None = None` as {"anyOf": [{"type": "string"}, {"type": "null"}], "default": null}.
    The model never needs to send null (leaving a filter out means the same), so only {"type": "string"} is
    shown. That is about a third of the schema's tokens; validation is unchanged (it comes from the Python types).
    """
    for prop in schema.get("properties", {}).values():
        any_of = prop.get("anyOf")
        if any_of and len(any_of) == 2 and {"type": "null"} in any_of:
            del prop["anyOf"]
            prop.update(next(option for option in any_of if option != {"type": "null"}))
        if "default" in prop and prop["default"] is None:
            del prop["default"]


class _Strict(BaseModel):
    # extra="forbid": unknown keys are rejected (JSON Schema `additionalProperties: false`), e.g. `fillNumber`.
    model_config = ConfigDict(extra="forbid", json_schema_extra=_compact_schema)


# --------------------------------------------------------------------------- #
# Shapes used by several filters
# --------------------------------------------------------------------------- #

Operator = Literal["<", "<=", "=", ">=", ">"]


# No docstrings on these three: Pydantic would show a class docstring as a description, repeated in
# every filter that uses the class (18 comparisons, 5 time windows).

class CompareInt(_Strict):  # {"operator": ">", "limit": 5}
    operator: Operator
    limit: Annotated[int, Field(ge=0)]


class CompareNumber(_Strict):  # {"operator": ">", "limit": 0.5}
    operator: Operator
    limit: Annotated[float, Field(ge=0)]


class TimeWindow(_Strict):  # {"from": ..., "to": ...}; either side may be left out
    model_config = ConfigDict(extra="forbid", populate_by_name=True, json_schema_extra=_compact_schema)

    # `from` is a Python keyword, so the field is `from_` with the JSON name "from".
    from_: Annotated[str | None, Field(alias="from", description='UTC ISO-8601, e.g. "2024-01-01T00:00:00Z"; in the past.')] = None
    to: Annotated[str | None, Field(description="UTC ISO-8601, after `from`.")] = None


# --------------------------------------------------------------------------- #
# Filters with their own structure
# --------------------------------------------------------------------------- #

class DetectorsFilter(_Strict):
    operator: Annotated[Literal["or", "and", "none"],
                        Field(description="or: any of them took part; and: all of them; none: none of them.")]
    values: Annotated[str, Field(description=(
        "Comma list from: CEN, CPV, CTP, EMC, EVP, EVS, FDD, FT0, FV0, GLO, GMU, HMP, ITS, MCH, MFT, MID, MTE, "
        'MUD, PHS, TOF, TPC, TRD, TST, VTX, ZDC. E.g. "ITS,TPC".'))]


class TagsFilter(_Strict):
    values: Annotated[list[str], Field(description='Exact tag names, e.g. "ITS", "TPC", "Not for physics", "Special Run 2024".')]
    operation: Literal["and", "or", "none-of"]


class EorReasonFilter(_Strict):
    category: str | None = None
    title: str | None = None
    description: Annotated[str | None, Field(description="Matches text contained in the reason's description.")] = None


class MagnetsFilter(_Strict):
    l3: int | None = None
    dipole: int | None = None


class GaqFilter(_Strict):
    notBadFraction: CompareNumber | None = None
    mcReproducibleAsNotBad: bool | None = None


# --------------------------------------------------------------------------- #
# Allowed values (from RunFilterDto.js and filter_values.json, synced 2026-10-07)
# --------------------------------------------------------------------------- #

Definition = Literal["PHYSICS", "COSMICS", "TECHNICAL", "SYNTHETIC", "CALIBRATION", "COMMISSIONING"]
RunQuality = Literal["good", "bad", "test", "none"]
CalibrationStatus = Literal["SUCCESS", "FAILED", "NO STATUS"]
TriggerValue = Literal["OFF", "LTU", "CTP"]
BeamMode = Literal["ADJUST", "BEAM DUMP", "CYCLING", "FLAT TOP", "INJECTION PHYSICS BEAM", "INJECTION PROBE BEAM",
                   "INJECTION SETUP BEAM", "LOST BEAMS", "NO BEAM", "PREPARE RAMP", "RAMP", "RAMP DOWN", "SETUP",
                   "SQUEEZE", "STABLE BEAMS"]
BeamType = Literal["PROTON - PROTON", "PB82 - PB82", "PROTON - O8", "O8 - O8", "NE10 - NE10"]
PdpBeamType = Literal["pp", "PbPb", "pO", "OO", "NeNe", "cosmic", "technical"]
RunTypeId = Literal["1", "2", "3", "4", "5", "6", "7", "9", "10", "11", "12", "13", "14", "15", "16", "17", "18", "19",
                    "21", "22", "23", "24", "25", "26", "27"]


# --------------------------------------------------------------------------- #
# All 42 /runs filters
# --------------------------------------------------------------------------- #

class RunsFilters(_Strict):
    """One entry per condition; all entries must match."""

    @model_validator(mode="before")
    @classmethod
    def _suggest_filter_names(cls, data: Any) -> Any:
        """A filter name that does not exist -> an error naming the closest real ones.

        Pydantic's own message ("Extra inputs are not permitted") does not say which names are valid, and the
        LLM then tends to drop the condition instead of fixing it (e.g. `runQuality` instead of `runQualities`).
        """
        if not isinstance(data, dict):
            return data
        unknown = [name for name in data if name not in cls.model_fields]
        if not unknown:
            return data
        problems = []
        for name in unknown:
            close = difflib.get_close_matches(name, cls.model_fields, n=3, cutoff=0.6)
            problems.append(f"{name!r}: did you mean {' or '.join(close)}?" if close else f"{name!r}")
        message = "Unknown filter " + "; ".join(problems)
        if any("did you mean" not in p for p in problems):  # nothing close: list them all
            message += f". Valid filters: {', '.join(cls.model_fields)}"
        raise ValueError(message)

    # Which runs
    runNumbers: Annotated[str | None, Field(description='Comma list, ranges ok, e.g. "551890,551900-551905".')] = None
    fillNumbers: Annotated[str | None, Field(description='Comma list, e.g. "9867,9868".')] = None
    lhcPeriods: Annotated[str | None, Field(description='Comma list of period names, e.g. "LHC24aj,LHC24ak".')] = None
    environmentIds: Annotated[str | None, Field(description="Comma list of environment IDs.")] = None

    # Kind and quality of run
    definitions: Annotated[list[Definition] | None,
                           Field(description='What "PHYSICS runs", "COSMICS runs" etc. usually mean.')] = None
    runTypes: Annotated[list[RunTypeId] | None, Field(description=(
        "Run type IDs, not names; for PHYSICS/COSMICS/... prefer `definitions`. PHYSICS=1, SYNTHETIC=2, NONE=3, "
        "TECHNICAL=4, LASER=5, CALIBRATION_DIGITAL_SCAN=6, CALIBRATION_ANALOG_SCAN=7, PEDESTAL=9, "
        "CALIBRATION_THR_SCAN=10, CALIBRATION_VCASN_TUNING=11, CALIBRATION_ITHR_TUNING=12, PULSER=13, TEST=14, "
        "CALIBRATION=15, COSMICS=16, CALIB_NOISE=17, ppMC=18, PEDESTALS=19, NOISE=21, STANDALONE=22, "
        "CALIBRATION_FHR=23, CALIBRATION_PULSE_LENGTH=24, CALIBRATION_VRESETD=25, ALTRO=26, "
        "CALIBRATION_ALTRO_VALIDATION=27."))] = None
    runQualities: list[RunQuality] | None = None
    calibrationStatuses: list[CalibrationStatus] | None = None
    triggerValues: list[TriggerValue] | None = None

    # Beam
    beamModes: list[BeamMode] | None = None
    beamTypes: Annotated[list[BeamType] | None, Field(
        description='LHC beam types: proton-proton is "PROTON - PROTON", Pb-Pb is "PB82 - PB82".')] = None
    pdpBeamTypes: list[PdpBeamType] | None = None

    # Detectors and tags
    detectors: DetectorsFilter | None = None
    tags: TagsFilter | None = None

    # Time windows
    o2start: Annotated[TimeWindow | None, Field(description="When the run started (O2).")] = None
    o2end: Annotated[TimeWindow | None, Field(description="When the run ended (O2).")] = None
    trgStart: Annotated[TimeWindow | None, Field(description="When the trigger started.")] = None
    trgEnd: Annotated[TimeWindow | None, Field(description="When the trigger stopped.")] = None
    updatedAt: Annotated[TimeWindow | None, Field(description="When the run's record was last changed.")] = None

    # Numeric comparisons
    runDuration: Annotated[CompareInt | None, Field(description="Run duration in milliseconds (1 h = 3600000).")] = None
    nDetectors: Annotated[CompareInt | None, Field(description="Number of detectors in the run.")] = None
    nFlps: Annotated[CompareInt | None, Field(description="Number of FLPs.")] = None
    nEpns: Annotated[CompareInt | None, Field(description="Number of EPNs.")] = None
    ctfFileCount: CompareInt | None = None
    tfFileCount: CompareInt | None = None
    otherFileCount: CompareInt | None = None
    muInelasticInteractionRate: CompareNumber | None = None
    inelasticInteractionRateAvg: Annotated[CompareNumber | None, Field(description="Hz.")] = None
    inelasticInteractionRateAtStart: Annotated[CompareNumber | None, Field(description="Hz.")] = None
    inelasticInteractionRateAtMid: Annotated[CompareNumber | None, Field(description="Hz.")] = None
    inelasticInteractionRateAtEnd: Annotated[CompareNumber | None, Field(description="Hz.")] = None

    # Run setup
    dcs: Annotated[bool | None, Field(description="DCS was included.")] = None
    ddflp: Annotated[bool | None, Field(description="Data distribution (FLP) was included.")] = None
    epn: Annotated[bool | None, Field(description="EPNs were included.")] = None
    odcTopologyFullName: str | None = None
    magnets: Annotated[MagnetsFilter | None, Field(description="Magnet currents.")] = None
    eorReason: Annotated[EorReasonFilter | None, Field(description="End-of-run reason; each given field must match.")] = None

    # Data passes and QC
    lhcPeriodIds: list[Annotated[int, Field(ge=1)]] | None = None
    dataPassIds: list[int] | None = None
    simulationPassIds: list[int] | None = None
    gaq: Annotated[GaqFilter | None, Field(
        description="Global quality. Only together with exactly one ID in `dataPassIds`.")] = None
    detectorsQcNotBadFraction: Annotated[dict[str, CompareNumber | bool] | None, Field(description=(
        'Per-detector QC not-bad fraction: keys "_<detectorId>" with a comparison, plus optional '
        '"mcReproducibleAsNotBad": bool. Only together with exactly one ID across `dataPassIds`, '
        "`simulationPassIds` and `lhcPeriodIds`."))] = None


# --------------------------------------------------------------------------- #
# The tool's other parameters
# --------------------------------------------------------------------------- #

RunsSortBy = Annotated[Literal["runNumber", "id"], Field(description="Column to sort on.")]
Order = Annotated[Literal["asc", "desc"], Field(description='"desc" for latest first.')]
Limit = Annotated[int, Field(ge=1, le=100, description="Rows to return. Use 1 when only `meta.page.totalCount` is needed.")]
Offset = Annotated[int, Field(ge=0, description="Rows to skip, for the next page.")]
