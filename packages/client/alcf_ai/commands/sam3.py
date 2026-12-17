"""
`alcf-ai sam3`: SAM3 promptable segmentation through the direct promptable-segmentation endpoint.
"""

import logging
from pathlib import Path
from typing import Annotated

import typer
from rich.table import Table

from ..sam3 import DEFAULT_MODEL
from ._shared import (
    FromCollectionOpt,
    ToCollectionOpt,
    console,
    err_console,
    get_client,
    print_json,
    source_path,
    with_startup_wait,
)

logger = logging.getLogger(__name__)

cli = typer.Typer(no_args_is_help=True)

ModelOpt = Annotated[
    str,
    typer.Option(
        "--model",
        "-m",
        help="Catalog name of the SAM3 model, e.g. sam3-synaps-i for the "
        "SYNAPS-I fine-tune.",
    ),
]
WaitOpt = Annotated[
    bool,
    typer.Option("--wait/--no-wait", help="Wait through a cold start (shows the ETA)."),
]


@cli.command("submit-image")
def submit_image(
    ctx: typer.Context,
    image_uri: Annotated[
        str,
        typer.Argument(help="Local file, or a path/file:// URI in your staging area."),
    ],
    prompt: Annotated[str, typer.Argument(help="Text prompt naming what to segment.")],
    model: ModelOpt = DEFAULT_MODEL,
    save_labelmap: Annotated[
        Path | None,
        typer.Option("--save-labelmap", help="Write the label map as a .npy file."),
    ] = None,
    output: Annotated[
        Path | None,
        typer.Option(
            "--output", "-o", help="Write the result (boxes, scores) as JSON."
        ),
    ] = None,
    as_json: Annotated[
        bool, typer.Option("--json", help="Print the result JSON.")
    ] = False,
    wait: WaitOpt = True,
) -> None:
    """
    Segment one image by text prompt.

    A local file is uploaded to your staging area over HTTPS first; a path or
    file:// URI must already be in your staging area, given as its cluster path (see
    `alcf-ai staging info`).  The result comes back in the response, so there
    is nothing to stage out.  Preview it with scripts/sam3_preview.py.
    """
    if "://" in image_uri and not image_uri.startswith("file://"):
        raise typer.BadParameter(
            "remote URIs are not fetched by the server; download the image and "
            "pass the local file to stage it in",
            param_hint="IMAGE_URI",
        )

    client = get_client(ctx)

    if "://" not in image_uri and Path(image_uri).is_file():
        logger.info(f"{image_uri} is a local file; staging in...")
        stagein = client.staging.stage_in(Path(image_uri), Path(Path(image_uri).name))
        data_uri = client.staging.remote_path(stagein)
    else:
        data_uri = image_uri

    result = with_startup_wait(
        lambda: client.sam3.submit_image(data_uri, prompt, model=model),
        model=model,
        wait=wait,
        timeout=1800,
    )

    if save_labelmap is not None:
        result.save_labelmap(save_labelmap)
        err_console.print(f"[dim]Saved label map to {save_labelmap}[/]")
    if output is not None:
        output.write_text(result.model_dump_json(exclude={"labelmap_npy"}, indent=2))
        err_console.print(f"[dim]Saved result to {output}[/]")

    if as_json:
        print_json(result.model_dump(exclude={"labelmap_npy"}))
        return

    table = Table(title=f"{result.num_objects} object(s) for {prompt!r}")
    table.add_column("#", justify="right")
    table.add_column("Score", justify="right")
    table.add_column("Box (x1, y1, x2, y2)")
    for i, (score, box) in enumerate(zip(result.scores, result.boxes), start=1):
        table.add_row(str(i), f"{score:.3f}", ", ".join(f"{v:.0f}" for v in box))
    console.print(table)


@cli.command("submit-batch")
def submit_batch(
    ctx: typer.Context,
    dataset_path: Annotated[
        Path,
        typer.Argument(help="WebDataset tar (see scripts/sam3_create_webdataset.py)."),
    ],
    from_collection_id: FromCollectionOpt = None,
    to_collection_id: ToCollectionOpt = None,
    output: Annotated[
        Path | None,
        typer.Option(
            "--output",
            "-o",
            help="Where to put the results tar (default: <input>.results.tar, "
            "next to the input).",
        ),
    ] = None,
    model: ModelOpt = DEFAULT_MODEL,
    wait: WaitOpt = True,
) -> None:
    """
    Stage in a WebDataset tar, run batch segmentation, and bring back the
    results tar.

    The tar is uploaded from this machine over HTTPS, or transferred with
    Globus from --from-collection-id.  Results come back the same way unless
    --to-collection-id says otherwise.
    """
    client = get_client(ctx)
    dataset_path = source_path(dataset_path, from_collection_id)
    if from_collection_id is None and not dataset_path.is_file():
        raise typer.BadParameter(
            f"{dataset_path} is not a local file", param_hint="DATASET_PATH"
        )

    logger.info(f"Staging in {dataset_path}")
    stagein = client.staging.stage_in(
        dataset_path, Path(dataset_path.name), from_collection_id=from_collection_id
    )
    logger.info(f"Stage in complete: {stagein}")

    result = with_startup_wait(
        lambda: client.sam3.submit_batch(
            client.staging.remote_path(stagein), model=model
        ),
        model=model,
        wait=wait,
        timeout=1800,
    )
    logger.info(f"Inference completed: {result}")

    to_collection_id = to_collection_id or from_collection_id
    output = source_path(
        output or dataset_path.with_suffix(".results.tar"), to_collection_id
    )
    stageout = client.staging.stage_out(
        Path(Path(result.result_path).name), output, to_collection_id=to_collection_id
    )
    logger.info(f"Stage out complete: {stageout}")
    print_json(result)
