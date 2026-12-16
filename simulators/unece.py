"""UN/CEFACT common codes <-> OPC-UA EUInformation.UnitId (OPC-UA Part 8, annex on units).

The UnitId packs the (up to 3) ASCII characters of the common code big-endian into 24 bits:
"CEL" (degree Celsius) -> 0x43454C = 4408652.
"""


def code_to_unit_id(code: str) -> int:
    if not 1 <= len(code) <= 3 or not code.isascii():
        raise ValueError(f"not a UN/CEFACT common code: {code!r}")
    return int.from_bytes(code.encode("ascii"), "big")


def unit_id_to_code(unit_id: int) -> str:
    return unit_id.to_bytes(3, "big").lstrip(b"\x00").decode("ascii")
