from __future__ import annotations

import inspect
from typing import Any

from fastapi import Depends, FastAPI, Query, Request
from pydantic import BaseModel

from src.datahub.contracts.specs import PluginSpec, QueryRouteSpec
from src.datahub.storage.sqlite import DataHubStore

from .auth import require_scope


class QueryPage(BaseModel):
    items: list[dict[str, Any]]
    total: int
    limit: int
    offset: int


def register_query_routes(app: FastAPI, plugins: list[PluginSpec], store: DataHubStore) -> None:
    for plugin in plugins:
        for route_spec in plugin.query_routes:
            _register_query_route(app, route_spec, store)


def _register_query_route(app: FastAPI, route: QueryRouteSpec, store: DataHubStore) -> None:
    filter_items = list(route.query_filters.items())

    def handler(**kwargs: Any) -> QueryPage:
        kwargs.pop("request")
        limit = int(kwargs.pop("limit"))
        offset = int(kwargs.pop("offset"))
        filters = {
            column: kwargs[param_name]
            for column, param_name in filter_items
            if kwargs.get(param_name) is not None
        }
        page = store.query_table_page(route.table, filters, limit=limit, offset=offset)
        return QueryPage(
            items=page["items"],
            total=page["total"],
            limit=limit,
            offset=offset,
        )

    parameters = [
        inspect.Parameter("request", inspect.Parameter.POSITIONAL_OR_KEYWORD, annotation=Request),
        inspect.Parameter(
            "limit",
            inspect.Parameter.POSITIONAL_OR_KEYWORD,
            default=Query(default=route.default_limit, ge=1, le=route.max_limit),
            annotation=int,
        ),
        inspect.Parameter(
            "offset",
            inspect.Parameter.POSITIONAL_OR_KEYWORD,
            default=Query(default=0, ge=0),
            annotation=int,
        ),
    ]
    for _column, param_name in filter_items:
        parameters.append(
            inspect.Parameter(
                param_name,
                inspect.Parameter.POSITIONAL_OR_KEYWORD,
                default=Query(default=None),
                annotation=str | None,
            )
        )
    handler.__signature__ = inspect.Signature(parameters)  # type: ignore[attr-defined]
    handler.__name__ = f"query_{route.table}"

    app.add_api_route(
        route.path,
        handler,
        methods=["GET"],
        dependencies=[Depends(require_scope(store, "query"))],
        name=f"query_{route.table}",
        summary=f"Query {route.table}",
        response_model=QueryPage,
    )
