import logging
import socket
import threading
from contextlib import asynccontextmanager
from functools import partial
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Annotated, AsyncGenerator, cast

import uvicorn
from fastapi import Depends, FastAPI, Request
from fastapi.responses import JSONResponse

from first_common.errors import FirstError, ReplicaStartError
from first_common.schema.pilot import (
    AddressInfo,
    PilotJobStatus,
    PilotRuntimeConfig,
    ReplicaInfo,
    ReplicaStartRequest,
)

from .admission import admit_nodes
from .host_commands import resolve_interface_ips
from .nginx_manager import (
    NginxManager,
    NodeMonitorProxy,
    ReplicaUpstream,
    check_server_cert_expiry,
    check_server_cert_name,
)
from .node_monitor import NodeMonitor
from .replica_manager import ReplicaManager

logger = logging.getLogger(__name__)


class _PilotManager:
    def __init__(self, config: PilotRuntimeConfig, nginx_tmpdir: Path) -> None:
        self.config = config
        check_server_cert_expiry(config.server_crt, config.walltime_min)
        check_server_cert_name(config.server_crt, config.cluster)
        interface_ips = resolve_interface_ips(config.network_interfaces)
        self.nginx = NginxManager(self.config, nginx_tmpdir, interface_ips)
        self.replica_manager = ReplicaManager(self.config)
        # Serializes snapshot + reload so a concurrent start/stop cannot apply
        # an older replica set after a newer one.
        self._nginx_lock = threading.Lock()
        self._stopping = False
        self.node_monitor: NodeMonitor | None = None
        opt = config.node_monitor
        if opt is not None:
            head_ip = None
            if (
                opt.interface in config.network_interfaces
                and opt.port != config.external_port
            ):
                try:
                    head_ip = resolve_interface_ips([opt.interface])[0]
                except RuntimeError:
                    pass  # Monitoring does not change admission or readiness.
            if head_ip is not None:
                self.node_monitor = NodeMonitor(
                    opt,
                    self.replica_manager.node_hostnames,
                    config.gpu_discovery,
                    head_ip,
                    config.workdir,
                    partial(
                        self._install_monitor_routes, head_ip=head_ip, port=opt.port
                    ),
                    access_log_path=self.nginx.access_log_path,
                )
            else:
                logger.warning("Optional node monitor: interface or port not usable")
        self._endpoint = AddressInfo(
            hostname=socket.gethostname(),
            ip=interface_ips[0],
            external_port=self.config.external_port,
            control_path=self.nginx.control_path,
        )
        logger.info("Advertising pilot endpoint %s", self._endpoint.base_url)

    def start(self, readyfile: Path) -> None:
        self.nginx.start()
        self.nginx.wait_until_healthy()
        logger.info("nginx healthy on port %d", self.config.external_port)
        self.replica_manager.start_inventory_refresh()
        readyfile.write_text(self._endpoint.model_dump_json())
        logger.info("readyfile written: %s", readyfile)
        if self.node_monitor is not None:
            self.node_monitor.start()

    def stop(self) -> None:
        with self._nginx_lock:
            self._stopping = True
            self.nginx.stop()
        if self.node_monitor is not None:
            self.node_monitor.stop()
        self.replica_manager.stop_all()

    def _reload_nginx(self) -> None:
        with self._nginx_lock:
            self.nginx.reload(self._replica_upstreams())

    def _replica_upstreams(self) -> list[ReplicaUpstream]:
        return [
            ReplicaUpstream(name=r.name, uds=r.uds, paths=r.proxy_paths)
            for r in self.replica_manager.get_replicas()
        ]

    def _install_monitor_routes(
        self, addresses: tuple[str, ...], token: str, *, head_ip: str, port: int
    ) -> None:
        with self._nginx_lock:
            if not self._stopping and self.node_monitor is not None:
                self.nginx.reload(
                    self._replica_upstreams(),
                    NodeMonitorProxy(
                        self.node_monitor.incarnation, addresses, head_ip, port, token
                    ),
                )

    def _replica_url(self, name: str) -> str:
        return f"{self._endpoint.base_url}/replicas/{name}/"

    def start_replica(
        self, replica: ReplicaStartRequest, request_id: str | None = None
    ) -> None:
        """
        Start a replica and route it through NGINX, or fail with nothing left
        running.
        """
        self.replica_manager.start_replica(replica, request_id)
        try:
            self._reload_nginx()
        except Exception as e:
            logger.exception(
                "nginx reload failed; rolling back replica %s", replica.name
            )
            message = f"NGINX reload failed for replica {replica.name}: {e}"
            try:
                self.replica_manager.stop_replica(replica.name, request_id)
            except Exception as stop_exc:
                # Still registered (terminating) and holding its GPUs until a
                # later stop-replica succeeds.
                logger.exception("rollback of replica %s failed", replica.name)
                message += f"; rollback incomplete: {stop_exc}"
            raise ReplicaStartError(message) from e

    def stop_replica(self, replica_name: str, request_id: str | None = None) -> None:
        self.replica_manager.stop_replica(replica_name, request_id)
        try:
            self._reload_nginx()
        except Exception:
            # The replica is gone; its stale route is dropped by the next reload.
            logger.exception(
                "nginx reload failed after stopping replica %s", replica_name
            )

    def get_status(self) -> PilotJobStatus:
        replica_statuses = [
            ReplicaInfo(
                name=r.name,
                url=self._replica_url(r.name),
                state=r.state,
                started_at=r.started_at,
                state_message=r.state_message,
                served_model_name=r.launch_spec.served_model_name,
                resources=r.resources,
                log_path=r.log_path,
            )
            for r in self.replica_manager.get_replicas()
        ]
        return PilotJobStatus(
            resources=self.replica_manager.get_resources(),
            replicas=replica_statuses,
            node_monitor_incarnation=self.node_monitor.incarnation
            if self.node_monitor
            else None,
        )

    def get_replica_logs(self, replica_name: str) -> str:
        replica = self.replica_manager.get_replica(replica_name)
        return replica.get_logs()


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    config: PilotRuntimeConfig = app.state.config
    config.ensure_dirs()
    readyfile = config.readyfile_dir / f"{config.job_name}.ready.json"

    logging.basicConfig(
        level="INFO",
        format="%(asctime)s %(levelname)-8s %(name)s:%(lineno)d %(message)s",
    )

    admit_nodes(config)

    with TemporaryDirectory(
        dir=config.nginx_base_dir,
        prefix=f"pilot-{config.job_name}-",
        ignore_cleanup_errors=True,
    ) as nginx_tmpdir:
        manager = _PilotManager(config, Path(nginx_tmpdir))
        try:
            manager.start(readyfile)
            app.state.pilot_manager = manager
            yield
        finally:
            try:
                manager.stop()
            finally:
                readyfile.unlink(missing_ok=True)


app = FastAPI(lifespan=lifespan)


async def get_manager(request: Request) -> _PilotManager:
    return cast(_PilotManager, request.app.state.pilot_manager)


PilotManager = Annotated[_PilotManager, Depends(get_manager)]


@app.post("/start-replica")
def start_replica(
    replica: ReplicaStartRequest, request: Request, manager: PilotManager
) -> None:
    manager.start_replica(replica, request.headers.get("x-request-id"))


@app.post("/stop-replica/{replica_name:path}")
def stop_replica(replica_name: str, request: Request, manager: PilotManager) -> None:
    manager.stop_replica(replica_name, request.headers.get("x-request-id"))


@app.get("/status", response_model=PilotJobStatus)
def get_status(manager: PilotManager) -> PilotJobStatus:
    return manager.get_status()


@app.get("/logs/{replica_name:path}")
def get_replica_logs(replica_name: str, manager: PilotManager) -> str:
    return manager.get_replica_logs(replica_name)


@app.exception_handler(FirstError)
def handle_app_error(_request: Request, exc: FirstError) -> JSONResponse:
    return JSONResponse(
        {"error": {"code": exc.code, "message": str(exc), "info": exc.info}},
        status_code=exc.status_code,
    )


def entrypoint() -> None:
    config = PilotRuntimeConfig.load()
    app.state.config = config
    uvicorn.run(
        app,
        uds=config.control_uds_path.as_posix(),
        log_level="INFO",
    )
