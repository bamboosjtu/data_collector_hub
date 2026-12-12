def grants_scope(scopes: list[str], required: str) -> bool:
    """Ingestion always requires its own grant, including for administrators."""
    return required in scopes or (required == "query" and "admin" in scopes)
