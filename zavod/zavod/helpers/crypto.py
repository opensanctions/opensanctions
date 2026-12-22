import re

# Credit: https://gist.github.com/MBrassey/623f7b8d02766fa2d826bf9eca3fe005

# Add word boundaries (\b) to prevent matching partial cryptocurrency addresses
# embedded within longer strings. Ensures we extract only complete, standalone
# addresses rather than substrings that would be cut off or invalid.
CRYPTOS = {
    "ETH": r"\b0x[a-fA-F0-9]{40}\b",
    # bech32/bech32m (P2WPKH, P2WSH and taproot, up to 62 chars) plus legacy
    # base58 ("1..." P2PKH and "3..." P2SH). "3..." addresses are attributed
    # to Bitcoin: Litecoin deprecated the shared "3" version byte in favour
    # of "M..." addresses long ago, so ambiguity is resolved in BTC's favour.
    "BTC": r"\b(?:bc1[a-zA-HJ-NP-Z0-9]{11,71}|[13][a-km-zA-HJ-NP-Z1-9]{25,39})\b",
    "DASH": r"\bX[1-9A-HJ-NP-Za-km-z]{33}\b",
    # Standard addresses ("4...") and subaddresses ("8...").
    "XMR": r"\b[48][0-9ABC][1-9A-HJ-NP-Za-km-z]{93}\b",
    # Restricted to the base58 alphabet (no 0, O, I, l), otherwise any prose
    # word starting with "r" of the right length matches.
    "XRP": r"\br[1-9A-HJ-NP-Za-km-z]{24,34}\b",
    "LTC": r"\b(?:ltc1[a-zA-HJ-NP-Z0-9]{25,39}|[LM][a-km-zA-HJ-NP-Z1-9]{25,39})\b",
    "BCH": r"\bbitcoincash:q[a-z0-9]{41}\b",
    "DOGE": r"\bD{1}[5-9A-HJ-NP-U]{1}[1-9A-HJ-NP-Za-km-z]{32}\b",
    "TRON": r"\bT[1-9A-HJ-NP-Za-km-z]{33}\b",
    # Nano: "nano_" (or the legacy "xrb_") prefix, then 60 characters of
    # Nano's base32 alphabet (no 0, 2, l or v). The first one is "1" or "3",
    # the last 8 are a Blake2b checksum.
    "XNO": r"\b(?:nano|xrb)_[13][13-9a-km-uw-z]{59}\b",
}
CRYPTOS_RE = {k: re.compile(v) for k, v in CRYPTOS.items()}


def extract_cryptos(text: str | None) -> dict[str, str]:
    """Extract cryptocurrency addresses from text.

    Args:
        text: The text to extract from.

    Returns:
        A set of cryptocurrency IDs, with currency code.
    """
    out: dict[str, str] = {}
    if text is None:
        return out
    for currency, v in CRYPTOS_RE.items():
        for key in v.findall(text):
            out[key] = currency
    return out
