"""
`alcf-ai staging`: inspect your staging area and move data in and out of it.
"""

from pathlib import Path
from typing import Annotated

import typer
from rich.table import Table

from ..staging import STAGING_COLLECTION_ROOT
from ..transfer import TransferResult
from ._shared import (
    FromCollectionOpt,
    JsonFlag,
    console,
    err_console,
    get_client,
    print_json,
    source_path,
)

cli = typer.Typer(no_args_is_help=True)

RecursiveOpt = Annotated[
    bool, typer.Option("--recursive", "-r", help="Copy a whole directory.")
]


def _report(verb: str, result: TransferResult) -> None:
    size = (
        f"{result.bytes_transferred:,} bytes"
        if result.bytes_transferred is not None
        else "done"
    )
    err_console.print(
        f"[green]{verb}[/] {result.source_path} → {result.destination_path} "
        f"[dim]({size} in {result.elapsed_seconds:.1f}s)[/]"
    )


@cli.command()
def info(ctx: typer.Context, as_json: bool = JsonFlag) -> None:
    """Show (creating it if needed) your staging area."""
    area = get_client(ctx).staging.ensure_staging_area()
    if as_json:
        print_json(area)
        return
    console.print(f"Globus collection: {area.collection_id}")
    console.print(f"Collection path:   {area.path}")
    console.print(
        f"Cluster path:      {STAGING_COLLECTION_ROOT}{area.path.lstrip('/')}"
    )


@cli.command("ls")
def ls(
    ctx: typer.Context,
    path: Annotated[
        str, typer.Argument(help="Directory, relative to your staging area.")
    ] = ".",
    as_json: bool = JsonFlag,
) -> None:
    """List a directory of your staging area."""
    entries = get_client(ctx).staging.ls(path)
    if as_json:
        print_json(entries)
        return
    table = Table(box=None)
    table.add_column("Name")
    table.add_column("Size", justify="right")
    table.add_column("Modified")
    for e in sorted(entries, key=lambda e: e["name"]):
        name = e["name"] + ("/" if e["type"] == "dir" else "")
        table.add_row(name, f"{e['size']:,}", str(e.get("last_modified") or ""))
    console.print(table)


@cli.command()
def upload(
    ctx: typer.Context,
    src: Annotated[Path, typer.Argument(help="File or directory to copy in.")],
    dst: Annotated[
        Path | None,
        typer.Argument(
            help="Destination, relative to your staging area (default: SRC's name)."
        ),
    ] = None,
    from_collection_id: FromCollectionOpt = None,
    recursive: RecursiveOpt = False,
) -> None:
    """Copy a file or directory into your staging area."""
    src = source_path(src, from_collection_id)
    if from_collection_id is None and src.is_dir() and not recursive:
        raise typer.BadParameter(
            f"{src} is a directory; pass -r to copy it", param_hint="SRC"
        )
    result = get_client(ctx).staging.stage_in(
        src,
        dst or Path(src.name),
        from_collection_id=from_collection_id,
        recursive=recursive,
    )
    _report("Uploaded" if from_collection_id is None else "Transferred", result)


@cli.command()
def download(
    ctx: typer.Context,
    src: Annotated[
        Path, typer.Argument(help="File or directory, relative to your staging area.")
    ],
    dst: Annotated[
        Path | None,
        typer.Argument(help="Destination (default: SRC's name, in this directory)."),
    ] = None,
    to_collection_id: Annotated[
        str | None,
        typer.Option(
            "--to-collection-id",
            help="Globus collection to transfer to. Default: download to this "
            "machine over HTTPS.",
        ),
    ] = None,
    recursive: RecursiveOpt = False,
) -> None:
    """Copy a file or directory out of your staging area."""
    result = get_client(ctx).staging.stage_out(
        src,
        source_path(dst or Path(src.name), to_collection_id),
        to_collection_id=to_collection_id,
        recursive=recursive,
    )
    _report("Downloaded" if to_collection_id is None else "Transferred", result)
