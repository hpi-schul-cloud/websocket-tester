# WebSocket and HTTP connection tester

A small browser dashboard whose backend pod makes paced HTTP GET and WebSocket attempts. Run one replica: run ownership and events are held in process memory, so scaling replicas would break command/event routing and could change the observed egress source IP.

## Local development

Install Go 1.23 or newer, then run:

```sh
go mod download
go run .
```

Open <http://localhost:8080>. The app includes a controlled smoke-test target in the same process (HTTP at `http://localhost:8080/test-target/health`, WebSocket at `ws://localhost:8080/test-target/ws`). Select a low maximum and a delay of at least one second for a conservative check. These self-target URLs verify app behavior and stop handling; use your authorized external target to measure network or WAF limits.

The API starts a run with `POST /api/runs` and a JSON body containing a UUID `run_id` and `config` (`ws_url`, `max_connections`, `delay_ms`, `http_url`, `http_mode`, and `http_interval_ms`). Subscribe to `/api/runs/{id}/events` with Server-Sent Events, stop it with `POST /api/runs/{id}/stop`, or read current state with `GET /api/runs/{id}`. Limits are enforced by the server (1–500 sockets, 100–60000 ms pacing). Run IDs appear in every structured JSON log line. Target credentials are removed and sensitive query values are redacted in logs.

HTTP checks run serially after each WebSocket creation attempt or on an independent interval. The service does not retry failed checks. Each run closes its own open WebSockets when stopped. Runs are in-memory and disappear after stop or process restart.

## Container

```sh
docker build -t connection-tester:local .
docker run --rm -p 8080:8080 connection-tester:local
```

## Helm and Minikube

Build/load the app image into Minikube, then install the single deployment:

```sh
minikube image build -t connection-tester:local .
minikube image load connection-tester:local
helm upgrade --install connection-tester charts/connection-tester \
  --set image.repository=connection-tester --set image.tag=local --set image.pullPolicy=IfNotPresent
kubectl port-forward svc/connection-tester-connection-tester 8080:80
```

Open <http://localhost:8080> and use `ws://localhost:8080/test-target/ws` plus `http://localhost:8080/test-target/health`. Keep the replica count at one. Use low connection counts and stop the run to confirm all sockets close. For regular local Docker builds instead of `minikube image build`, build with Docker and load using `minikube image load connection-tester:local`.

## GitHub publishing

The validation workflow builds the application image and lints/renders the local chart. Pushing a tag like `v0.1.0` publishes the image to `ghcr.io/hpi-schul-cloud/websocket-tester:v0.1.0` and updates the `latest` tag. The chart itself is installed from this checkout; no chart repository or Pages setup is required.

The current GHCR package is private. On each cluster, create a Kubernetes image pull secret using a token with `read:packages` (set these environment variables in your shell first):

```sh
git clone git@github.com:hpi-schul-cloud/websocket-tester.git
cd websocket-tester
kubectl create namespace connection-tester
kubectl create secret docker-registry ghcr-pull \
  --namespace connection-tester \
  --docker-server=ghcr.io \
  --docker-username="$GHCR_USERNAME" \
  --docker-password="$GHCR_READ_PACKAGES_TOKEN"
helm upgrade --install connection-tester ./charts/connection-tester \
  --namespace connection-tester \
  --set image.repository=ghcr.io/hpi-schul-cloud/websocket-tester \
  --set image.tag=v0.1.0 \
  --set imagePullSecrets[0].name=ghcr-pull
kubectl port-forward --namespace connection-tester svc/connection-tester-connection-tester 8080:80
```

Open <http://localhost:8080>. If the package is made public later, omit the pull-secret setup and `imagePullSecrets` value. The publishing workflow requires Actions to be allowed to create packages in repository settings.
