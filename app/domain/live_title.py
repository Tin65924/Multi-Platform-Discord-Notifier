"""Eligibility for TikTok LIVE and upload notifications."""
import unicodedata


def title_eligibility(title: str | None) -> str:
    if not isinstance(title, str) or not title.strip():
        return "unverified"
    text = unicodedata.normalize("NFKC", title).casefold()
    return "match" if "playtopia" in text else "no_match"


def upload_eligibility(item: dict) -> str:
    """Read only the verified post's own text and hashtag metadata."""
    fields = [item.get(key) for key in ("title", "desc", "description", "caption")]
    for key, name in (("challenges", "title"), ("textExtra", "hashtagName"),
                      ("contents", "desc")):
        entries = item.get(key)
        if isinstance(entries, list):
            fields.extend(entry.get(name) for entry in entries if isinstance(entry, dict))
    states = {title_eligibility(value) for value in fields}
    if "match" in states:
        return "match"
    return "no_match" if "no_match" in states else "unverified"
