"""
`alcf-ai dinov3`: DINOv3 folder segmentation through the direct segmentation endpoint.
"""

import logging
from pathlib import Path
from typing import Annotated

import typer

from ..dinov3 import DEFAULT_MODEL
from ._shared import (
    FromCollectionOpt,
    ToCollectionOpt,
    get_client,
    print_json,
    source_path,
    with_startup_wait,
)

logger = logging.getLogger(__name__)

cli = typer.Typer(no_args_is_help=True)


@cli.command()
def submit(
    ctx: typer.Context,
    input_dir: Annotated[Path, typer.Argument(help="Folder of images to segment.")],
    from_collection_id: FromCollectionOpt = None,
    to_collection_id: ToCollectionOpt = None,
    output_dir: Annotated[
        Path | None,
        typer.Option(
            help="Where to put the results folder "
            "(default: the service-named results folder, next to the input)."
        ),
    ] = None,
    model: Annotated[
        str, typer.Option("--model", "-m", help="Catalog name of the DINOv3 model.")
    ] = DEFAULT_MODEL,
    project: Annotated[
        str | None, typer.Option(help="DINOv3 project/class set.")
    ] = None,
    checkpoint: Annotated[
        str | None,
        typer.Option(
            help="Name of a checkpoint the server was launched with "
            "(default: the server's default). Not a path."
        ),
    ] = None,
    save_overlay: Annotated[
        bool, typer.Option(help="Also render color overlays alongside the masks.")
    ] = False,
    batch_size: Annotated[
        int | None, typer.Option(min=1, max=64, help="GPU dataloader batch size.")
    ] = None,
    num_workers: Annotated[
        int | None, typer.Option(min=0, max=16, help="Dataloader worker count.")
    ] = None,
    wait: Annotated[
        bool,
        typer.Option(
            "--wait/--no-wait", help="Wait through a cold start (shows the ETA)."
        ),
    ] = True,
) -> None:
    """
    Stage in a folder of images, run DINOv3 segmentation, and bring back the
    results folder (semantic masks, and overlays if requested).

    The folder is uploaded from this machine over HTTPS, or transferred with
    Globus from --from-collection-id.  Results come back the same way unless
    --to-collection-id says otherwise.

    One folder is one inference request; shard large datasets into subfolders
    and submit them concurrently for higher throughput.
    """
    client = get_client(ctx)
    input_dir = source_path(input_dir, from_collection_id)
    if from_collection_id is None and not input_dir.is_dir():
        raise typer.BadParameter(
            f"{input_dir} is not a local folder", param_hint="INPUT_DIR"
        )

    logger.info(f"Staging in folder {input_dir}")
    stagein = client.staging.stage_in(
        input_dir,
        Path(input_dir.name),
        from_collection_id=from_collection_id,
        recursive=True,
    )
    logger.info(f"Stage in complete: {stagein}")

    result = with_startup_wait(
        lambda: client.dinov3.submit(
            client.staging.remote_path(stagein),
            project=project,
            checkpoint=checkpoint,
            save_overlay=save_overlay or None,
            batch_size=batch_size,
            num_workers=num_workers,
            model=model,
        ),
        model=model,
        wait=wait,
        timeout=1800,
    )
    logger.info(f"Inference completed: {result}")

    # The service derives the results directory itself and reports it back as
    # mask_dir (== <results_dir>/semantic_masks). Stage out that directory.
    results_dirname = Path(result.mask_dir).parent.name
    to_collection_id = to_collection_id or from_collection_id
    if output_dir is None:
        output_dir = input_dir.with_name(results_dirname)
    output_dir = source_path(output_dir, to_collection_id)
    logger.info(f"Staging out results folder to {output_dir}")
    stageout = client.staging.stage_out(
        Path(results_dirname),
        output_dir,
        to_collection_id=to_collection_id,
        recursive=True,
    )
    logger.info(f"Stage out complete: {stageout}")
    print_json(result)
