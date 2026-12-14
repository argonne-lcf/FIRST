"""Public URL prefixes of the gateway, shared by the routers and by code that
builds or matches paths."""

# Every public route is under API_PREFIX, except the V1 shim. The host NGINX
# proxies the whole prefix, so a route mounted under it is on the internet:
# never mount an admin route here (those live on the loopback control server).
API_PREFIX = "/api"

# Temporary V1 compatibility shim (routes/v1_compat.py).
V1_COMPAT_PREFIX = "/resource_server"
