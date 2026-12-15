"""Walk a FastAPI app's routes as they are served, on any FastAPI version.

FastAPI up to 0.136 copies an included router's routes into the app, with the
including routers' dependencies merged in. Later versions include routers
lazily (app.routes holds wrappers) and expose the served routes through
`fastapi.routing.iter_route_contexts`.
"""

from dataclasses import dataclass
from typing import Any, Iterator

import fastapi.routing
from fastapi import FastAPI
from fastapi.dependencies.models import Dependant


@dataclass(frozen=True)
class ServedRoute:
    path: str
    route: Any  # the route as declared: its class, endpoint, methods
    dependant: Dependant | None  # including routers' dependencies merged in


def served_routes(app: FastAPI) -> Iterator[ServedRoute]:
    iter_route_contexts = getattr(fastapi.routing, "iter_route_contexts", None)
    if iter_route_contexts is None:
        for route in app.routes:
            yield ServedRoute(
                getattr(route, "path", repr(route)),
                route,
                getattr(route, "dependant", None),
            )
        return
    for context in iter_route_contexts(app.routes):
        yield ServedRoute(
            context.path or repr(context),
            context.original_route,
            getattr(context, "dependant", None),
        )


def dependency_calls(dependant: Dependant | None) -> Iterator[Any]:
    """Every dependency callable a route resolves, however deeply nested."""
    for dep in dependant.dependencies if dependant else ():
        yield dep.call
        yield from dependency_calls(dep)
