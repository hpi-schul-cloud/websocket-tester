# WebSocket and HTTP connection tester

A small browser dashboard for paced HTTP GET and WebSocket attempts. Clicking **Start** opens the test connections directly from the browser, through the ingress and into the target service. This makes the WebSocket handshakes visible in the browser's Network tab. The HTTP checks also run in the browser; cross-origin HTTP targets must allow CORS.

## Local development

Install Go 1.23 or newer, then run:

```sh
go mod download
go run .
```

Open <http://localhost:8080>. The app includes a controlled smoke-test target in the same process (HTTP at `http://localhost:8080/test-target/health`, WebSocket at `ws://localhost:8080/test-target/ws`). The dashboard fills these same-origin targets automatically, using `wss://` when the page is served over HTTPS. The default 25-second application heartbeat is answered by this self-test target; set the heartbeat interval to `0` for targets that do not support the matching JSON ping/pong messages. Select a low maximum and a delay of at least one second for a conservative check. These self-target URLs verify app behavior and stop handling; use your authorized external target to measure network or WAF limits.

The chart supports mounting the app below a URL prefix with `basePath`. It strips that prefix before routing requests and the dashboard automatically uses it for the HTTP, WebSocket, and event-log URLs. The chart also creates an ingress NetworkPolicy by default, allowing connections to the app port from the `ingress-controller` namespace. Set `networkPolicy.ingressControllerNamespace` if your controller uses another namespace, or `networkPolicy.enabled=false` if network policy management is handled elsewhere.

When using the dashboard, select **WS** in DevTools Network to inspect each browser-to-ingress WebSocket connection. Dashboard events are also sent to the same-origin `/api/client-events` endpoint under the configured base path and written as structured `browser_test_event` JSON log entries; target credentials are removed and sensitive query values are redacted. The app also retains a server-side run API for direct API clients; dashboard runs do not use it.

HTTP checks run after each WebSocket attempt or on an independent interval. The dashboard retries WebSocket attempts at the configured delay until stopped, and closes open sockets when you stop the run.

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

The GHCR package is public, so clusters can pull the image without credentials. Install the chart from this checkout:

```sh
git clone git@github.com:hpi-schul-cloud/websocket-tester.git
cd websocket-tester
kubectl create namespace connection-tester
helm upgrade --install connection-tester ./charts/connection-tester \
  --namespace connection-tester \
  --set image.repository=ghcr.io/hpi-schul-cloud/websocket-tester \
  --set image.tag=v0.1.6
kubectl port-forward --namespace connection-tester svc/connection-tester-connection-tester 8080:80
```

Open <http://localhost:8080>. The publishing workflow requires Actions to be allowed to create packages in repository settings.

To add the tester under `/connection-tester` on the existing main host, install it in namespace `main` with this ingress route. The more-specific path routes to the tester while the existing `/` route continues serving the main site:

```sh
helm upgrade --install connection-tester ./charts/connection-tester \
  --namespace main \
  --set basePath=/connection-tester \
  --set image.repository=ghcr.io/hpi-schul-cloud/websocket-tester \
  --set image.tag=v0.1.6 \
  --set ingress.enabled=true \
  --set ingress.className=nginx \
  --set-string 'ingress.annotations.nginx\.ingress\.kubernetes\.io/ssl-redirect=true' \
  --set 'ingress.hosts[0].host=main.brandenburg.schulcloud-verbund.org' \
  --set 'ingress.hosts[0].paths[0].path=/connection-tester' \
  --set 'ingress.hosts[0].paths[0].pathType=Prefix' \
  --set 'ingress.tls[0].hosts[0]=main.brandenburg.schulcloud-verbund.org'
```

Then open <https://main.brandenburg.schulcloud-verbund.org/connection-tester/>. The `/healthz` probe remains available to Kubernetes at the service root.
