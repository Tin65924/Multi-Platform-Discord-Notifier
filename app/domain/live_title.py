"""Eligibility for TikTok livestream notifications."""


def title_eligibility(title: str | None) -> str:
    if not isinstance(title, str) or not title.strip():
        return "unverified"
    return "match" if "playtopia" in title.casefold() else "no_match"
