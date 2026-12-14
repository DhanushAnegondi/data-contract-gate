import httpx

from contractgate.registry import drop_subject


def drop_subjects(registry_url: str, subjects: list[str]) -> None:
    with httpx.Client(base_url=registry_url, timeout=30) as client:
        for subject in subjects:
            drop_subject(client, subject)
