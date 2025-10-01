## Python Async Load Balancer

This project implements a **simple HTTP load balancer** in Python using `aiohttp` and `asyncio`. It is designed for learning, testing, or small-scale setups (e.g., with Docker Compose).

### Features

* **Backend Management**

  * Maintains a list of backend servers (`BackendServer`) with attributes like host, port, weight, and health status.
  * Supports multiple backend instances for load distribution.

* **Load Balancing Algorithms**

  * **Round-Robin** (default)
  * Least Connections
  * Weighted Round-Robin
  * Random

* **Health Checks**

  * Periodically checks the `/health` endpoint of each backend.
  * Marks unhealthy backends and skips them when routing requests.

* **Path-Based Request Routing**

  * Proxies all incoming requests (except internal `/health`, `/stats`, `/backends`) to a healthy backend.
  * Can be extended to route specific paths to specific services.

* **Proxy Functionality**

  * Forwards request method, headers, and body to backend.
  * Returns the backend response to the client.
  * Adds standard `X-Forwarded-*` headers.

* **Statistics Endpoint** (`/stats`)

  * Provides metrics like total requests, total errors, healthy backends, uptime, success rate, and error rate.

* **Health Endpoint** (`/health`)

  * Returns the health status of the load balancer and its backends.

* **Backends Endpoint** (`/backends`)

  * Lists all registered backend servers.

* **Async Implementation**

  * Uses `asyncio` for concurrent health checks and request proxying.
  * Efficiently handles multiple simultaneous connections with `aiohttp.ClientSession`.

* **Logging**

  * Color-coded logs for info, debug, warning, and errors.

### Example Usage

```python
lb = LoadBalancer(port=8081, health_check_interval=30)

# Add backends
lb.add_backend("localhost", 8000, weight=1)
lb.add_backend("localhost", 8001, weight=1)

# Set algorithm
lb.set_algorithm(Algorithm.ROUND_ROBIN)

# Start load balancer
asyncio.run(lb.start())
```

---

### Notes

* This load balancer mimics traditional pre-Kubernetes LB behavior: it directly manages backend instances and distributes requests.
* In modern Kubernetes deployments, path-based routing and load balancing are typically handled by Services and Ingress controllers.

---

