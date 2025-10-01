import asyncio
import time
from collections import defaultdict
from enum import Enum
from dataclasses import dataclass,asdict
import logging
import asyncio
from aiohttp import web
import aiohttp
import random

"""
Simple Load Balancer Implementation
A basic HTTP load balancer with health checking and supporting multiple algorithms
"""

# ANSI color codes
RESET = "\033[0m"
COLORS = {
    "DEBUG": "\033[36m",     # Cyan
    "INFO": "\033[32m",      # Green
    "WARNING": "\033[33m",   # Yellow
    "ERROR": "\033[31m",     # Red
    "CRITICAL": "\033[41m",  # Red background
}

class ColorFormatter(logging.Formatter):
    def format(self, record):
        log_fmt = "%(asctime)s - %(name)s - %(levelname)s - %(message)s"
        formatter = logging.Formatter(log_fmt)
        output = formatter.format(record)

        # Apply color based on level
        color = COLORS.get(record.levelname, RESET)
        return f"{color}{output}{RESET}"

# Configure logging
handler = logging.StreamHandler()
handler.setFormatter(ColorFormatter())
logger = logging.getLogger("loadbalancer")
logger.setLevel(logging.DEBUG)
logger.addHandler(handler)

class Algorithm(Enum):
    ROUND_ROBIN = "round_robin"
    LEAST_CONNECTIONS = "least_connections"
    WEIGHTED_ROUND_ROBIN = "weighted_round_robin"
    RANDOM = "random"

# represents individual server instance
@dataclass
class BackendServer:
    host: str
    port: int
    weight: int = 1
    healthy: bool = True
    active_connections: int = 0
    total_requests: int = 0
    last_health_check: float = 0

    @property
    def url(self):
        return f"http://{self.host}:{self.port}"

    @property
    def to_dict(self):
        return asdict(self)

@dataclass
class LoadBalancerStats:
    total_requests: int = 0
    total_errors: int = 0
    healthy_backends: int = 0
    total_backends: int = 0
    uptime_start: float = 0

    @property
    def to_dict(self):
        current_time = time.time()
        uptime = current_time - self.uptime_start if self.uptime_start > 0 else 0
        return {
            **asdict(self),
            'uptime_seconds': uptime,
            'error_rate': self.total_errors / max(self.total_requests, 1),
            'success_rate': (self.total_requests - self.total_errors)/ max(self.total_requests,1)
        }

# implementation class
class LoadBalancer:
    def __init__(self, port: int = 8888, health_check_interval: int = 30):
        self.port = port
        self.backends: list[BackendServer] = []
        self.algorithm = Algorithm.ROUND_ROBIN
        self.current_backend_index = 0
        self.health_check_interval = health_check_interval
        self.stats = LoadBalancerStats()
        self.connection_counts = defaultdict(int) #Active connections
        self.session = None # To make requests to backend
        self.health_check_task = None

    def add_backend(self, host: str, port: int, weight: int = 1):
        """Add a backend server"""
        backend = BackendServer(host=host, port=port, weight=weight)
        self.backends.append(backend)
        self.stats.total_backends = len(self.backends)
        logger.info(f"Added backend: {backend.url} (weight: {weight})")

    def set_algorithm(self, algorithm: Algorithm):
        """Set the load balancing algorithm"""
        self.algorithm = algorithm
        logger.info(f"Load balancing algorithm set to: {algorithm.value}")

    # returns coroutine, which is to be awaited or scheduled in event loop
    async def _check_backend_health(self, backend: BackendServer):
        """Check health of a single backend"""
        try:
            health_url = f"{backend.url}/health"
            async with self.session.get(health_url, timeout=aiohttp.ClientTimeout(total=5)) as response:  # creates as async context
                if response.status == 200:
                    if not backend.healthy:
                        logger.info(f"Backend {backend.url} is now healthy")
                    backend.healthy = True
                else:
                    if backend.healthy:
                        logger.warning(f"Backend {backend.url} health check failed: HTTP {response.status}")
                    backend.healthy = False
        except Exception as e:
            if backend.healthy:
                logger.warning(f"Backend {backend.url} health check failed: {e}")
            backend.healthy = False

        backend.last_health_check = time.time()

    async def _check_all_backend_health(self):
        """Check health of all backend servers"""
        if not self.session:
            return

        tasks = []
        for backend in self.backends:
            # Schedules the coroutine (_check_backend_health(backend)) to run immediately on the current event loop
            # and returns an asyncio.Task object. A Task is a wrapper around a coroutine that starts executing right away.
            task = asyncio.create_task(self._check_backend_health(backend))
            tasks.append(task)

        if tasks:
            # waits for all the given tasks to complete and returns a list of their results
            # await - ensures current coroutine is paused till all tasks complete
            # If return_exceptions were False, it would immediately raise exception and suspend other tasks.
            await asyncio.gather(*tasks, return_exceptions=True)
        self.stats.healthy_backends = sum(1 for b in self.backends if b.healthy)
        logger.info(f"Health check completed: {self.stats.healthy_backends}/{len(self.backends)} backends healthy")

    async def _health_check_loop(self):
        """Periodically check the health status of all servers"""
            # infinite loop that does health check and waits for
        while True:
            try:
                await self._check_all_backend_health()
                await asyncio.sleep(self.health_check_interval)
            except asyncio.CancelledError:
                logger.warning(f"Error in health check loop")
                break
            except Exception as e:
                logger.error(f"Error in health check loop: {e}")
                await asyncio.sleep(5)  # Shorter retry interval on error

    def _health_endpoint(self,request: aiohttp.web.Request):
        """Health check endpoint for the load balancer itself"""
        healthy_backends = sum(1 for b in self.backends if b.healthy)

        if healthy_backends > 0:
            return aiohttp.web.json_response({
                "status": "healthy",
                "healthy_backends": healthy_backends,
                "total_backends": len(self.backends)
            })
        else:
            return aiohttp.web.json_response({
                "status": "unhealthy",
                "healthy_backends": 0,
                "total_backends": len(self.backends)
            }, status=503)

    async def _stats_endpoint(self, request: aiohttp.web.Request):
        """Statistics endpoint"""
        return aiohttp.web.json_response({
            "load_balancer": self.stats.to_dict,
            "algorithm": self.algorithm.value,
            "backends": [backend.to_dict for backend in self.backends]
        })

    async def _backends_endpoint(self, request: aiohttp.web.Request):
        """Backends management endpoint"""
        if request.method == 'GET':
            return aiohttp.web.json_response([backend.to_dict for backend in self.backends])

        # For now, only support GET
        return aiohttp.web.Response(status=405, text="Method not allowed")

    async def _get_next_backend(self):
        """Get the next backend based on the selected algorithm"""
        healthy_backends = [b for b in self.backends if b.healthy]

        if not healthy_backends:
            logger.warning("No healthy servers detected. Cannot fulfil request at the moment")
            return None

        if self.algorithm == Algorithm.ROUND_ROBIN:
            backend = healthy_backends[self.current_backend_index % len(healthy_backends)]
            self.current_backend_index += 1
            return backend
        elif self.algorithm == Algorithm.LEAST_CONNECTIONS:
            return min(healthy_backends, key = lambda b: b.active_connections)
        elif self.algorithm == Algorithm.WEIGHTED_ROUND_ROBIN:
            weighted_backends = []
            for backend in healthy_backends:
                weighted_backends.extend([backend] * backend.weight)
            if weighted_backends:
                backend = weighted_backends[self.current_backend_index % len(weighted_backends)]
                self.current_backend_index += 1
                return backend
        elif self.algorithm == Algorithm.RANDOM:
            return random.choice(healthy_backends)
        return healthy_backends[0]

    async def _proxy_request(self, request: aiohttp.web.Request):
        """Proxy the request to a backend server"""
        backend = await self._get_next_backend()

        if not backend:
            self.stats.total_errors += 1
            return aiohttp.web.Response(
                text="No healthy backends available",
                status=503
            )

        # Track connection
        backend.active_connections += 1
        backend.total_requests += 1
        self.stats.total_requests += 1

        start_time = time.time()

        try:
            # Build target URL
            target_url = f"{backend.url}{request.path_qs}"

            # Prepare headers (remove hop-by-hop headers)
            headers = dict(request.headers)
            hop_by_hop = ['connection', 'keep-alive', 'proxy-authenticate',
                          'proxy-authorization', 'te', 'trailers', 'upgrade']
            for header in hop_by_hop:
                headers.pop(header, None)

            # Add X-Forwarded headers
            headers['X-Forwarded-For'] = request.remote
            headers['X-Forwarded-Proto'] = request.scheme
            headers['X-Forwarded-Host'] = request.host

            # Make request to backend
            async with self.session.request(
                    method=request.method,
                    url=target_url,
                    headers=headers,
                    data=await request.read() if request.can_read_body else None,
                    allow_redirects=False
            ) as backend_response:

                # Prepare response headers
                response_headers = dict(backend_response.headers)
                for header in hop_by_hop:
                    response_headers.pop(header, None)

                # Read response body
                body = await backend_response.read()

                # Create response
                response = aiohttp.web.Response(
                    body=body,
                    status=backend_response.status,
                    headers=response_headers
                )

                # Log request
                duration = time.time() - start_time
                logger.info(f"{request.method} {request.path} -> {backend.url} "
                            f"({backend_response.status}) {duration:.3f}s")

                return response

        except Exception as e:
            self.stats.total_errors += 1
            logger.error(f"Error proxying to {backend.url}: {e}")
            return aiohttp.web.Response(
                text=f"Backend error: {str(e)}",
                status=502
            )
        finally:
            backend.active_connections -= 1

    async def start(self):
        """To start the lb"""
        self.stats.uptime_start = time.time()
        connector = aiohttp.TCPConnector(
            limit = 100, # total simultaneous connections across all hosts
            limit_per_host=20, # max simultaneous connections to any single host
            ttl_dns_cache=300, # 5 mins: DNS cache TTL, with it enabled, the IP address from the first lookup is reused for subsequent connections to the same host.
            use_dns_cache=True, # enable aiohttp’s internal DNS cache
        )
        # total: upper time threshold for the entire request
        # connect: time within which tcp handshake must complete
        timeout = aiohttp.ClientTimeout(total=30, connect=10)
        self.session = aiohttp.ClientSession(
            connector=connector,
            timeout=timeout
        )
        self.health_check_task = asyncio.create_task(self._health_check_loop())

        # Initialize async webserver
        app = aiohttp.web.Application()
        # configure routes
        app.router.add_route('*', '/health', self._health_endpoint)
        app.router.add_route('*', '/stats', self._stats_endpoint)
        app.router.add_route('*', '/backends', self._backends_endpoint)
        app.router.add_route('*', '/{path:.*}', self._proxy_request)

        logger.info(f"Starting load balancer on port {self.port}")
        logger.info(f"Algorithm: {self.algorithm.value}")
        logger.info(f"Backends: {len(self.backends)}")

        # manager that knows how to hook the application into one or more listening “sites” (TCP sockets, Unix sockets, etc.).
        runner = aiohttp.web.AppRunner(app)
        # Asynchronously initializes the application so it’s ready to serve requests.
        await runner.setup()
        # TCPSite represents a concrete listening endpoint
        # could create multiple sites (e.g., different addresses/ports) for the same application.
        site = aiohttp.web.TCPSite(runner, '0.0.0.0', self.port)
        await site.start()

    async def stop(self):
        """Stop the load balancer"""
        if self.health_check_task:
            self.health_check_task.cancel()
            try:
                await self.health_check_task
            except asyncio.CancelledError:
                pass

        if self.session:
            await self.session.close()


async def main():
    """Main function to run the load balancer"""
    # Create load balancer
    lb = LoadBalancer(port=8081, health_check_interval=30)

    # Add some example backends (these would typically be configured via config file)
    lb.add_backend("localhost", 8000, weight=1)
    lb.add_backend("localhost", 8001, weight=1)
    lb.add_backend("localhost", 8002, weight=1)

    # You can change the algorithm
    lb.set_algorithm(Algorithm.ROUND_ROBIN)

    try:
        await lb.start()
        logger.info("Load balancer started. Press Ctrl+C to stop.")

        # Keep the load balancer running
        while True:
            await asyncio.sleep(1)

    except KeyboardInterrupt:
        logger.info("Shutting down load balancer...")
    finally:
        await lb.stop()


if __name__ == "__main__":
    asyncio.run(main())