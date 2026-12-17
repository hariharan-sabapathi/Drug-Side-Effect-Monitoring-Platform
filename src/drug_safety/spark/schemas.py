"""Explicit nested schema for one openFDA drug-event report (bronze).

No schema inference: inference would scan ~20 GB per quarter and can produce
different types in different quarters. Every field is read as a string, exactly
as FDA sends it; silver parses and decodes. Fields not listed here (for example
``openfda.spl_id`` or ``package_ndc``) are dropped on read.
"""

from pyspark.sql.types import ArrayType, StringType, StructField, StructType

CORRUPT_COLUMN = "_corrupt_record"


def _s(name: str) -> StructField:
    return StructField(name, StringType(), True)


OPENFDA_SCHEMA = StructType(
    [
        StructField("generic_name", ArrayType(StringType()), True),
        StructField("brand_name", ArrayType(StringType()), True),
        StructField("manufacturer_name", ArrayType(StringType()), True),
    ]
)

DRUG_SCHEMA = StructType(
    [
        _s("drugcharacterization"),
        _s("medicinalproduct"),
        _s("drugindication"),
        StructField("activesubstance", StructType([_s("activesubstancename")]), True),
        StructField("openfda", OPENFDA_SCHEMA, True),
    ]
)

REACTION_SCHEMA = StructType([_s("reactionmeddrapt"), _s("reactionoutcome")])

PATIENT_SCHEMA = StructType(
    [
        _s("patientonsetage"),
        _s("patientonsetageunit"),
        _s("patientsex"),
        StructField("reaction", ArrayType(REACTION_SCHEMA), True),
        StructField("drug", ArrayType(DRUG_SCHEMA), True),
    ]
)

REPORT_FIELDS = [
    _s("safetyreportid"),
    _s("safetyreportversion"),
    _s("receivedate"),
    _s("receiptdate"),
    _s("serious"),
    _s("seriousnessdeath"),
    _s("seriousnesshospitalization"),
    _s("seriousnesslifethreatening"),
    _s("seriousnessdisabling"),
    _s("seriousnesscongenitalanomali"),
    _s("seriousnessother"),
    _s("occurcountry"),
    _s("primarysourcecountry"),
    StructField("primarysource", StructType([_s("qualification"), _s("reportercountry")]), True),
    StructField("patient", PATIENT_SCHEMA, True),
]

# What bronze stores (nested, one row per report).
REPORT_SCHEMA = StructType(REPORT_FIELDS)

# What the JSON reader uses: the same plus the column for unparseable lines.
RAW_READ_SCHEMA = StructType(REPORT_FIELDS + [_s(CORRUPT_COLUMN)])
