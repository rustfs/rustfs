#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
CHART_DIR="$ROOT_DIR/helm/rustfs"

render_chart() {
  helm template rustfs "$CHART_DIR" \
    --namespace rustfs \
    --set mode.distributed.enabled=false \
    --set mode.standalone.enabled=true \
    --set secret.rustfs.access_key=test-access-key \
    --set secret.rustfs.secret_key=test-secret-key \
    "$@"
}

render_standalone_deployment() {
  render_chart "$@" |
    awk '
      /^# Source: rustfs\/templates\/deployment.yaml$/ { in_deployment = 1 }
      in_deployment && /^---$/ { exit }
      in_deployment { print }
    '
}

render_distributed_statefulset() {
  helm template rustfs "$CHART_DIR" \
    --namespace rustfs \
    --set secret.rustfs.access_key=test-access-key \
    --set secret.rustfs.secret_key=test-secret-key \
    "$@" |
    awk '
      /^# Source: rustfs\/templates\/statefulset.yaml$/ { in_statefulset = 1 }
      in_statefulset && /^---$/ { exit }
      in_statefulset { print }
    '
}

statefulset_env_names() {
  yq eval '[(.spec.template.spec.containers[0].env // [])[] | .name] | join(" ")' -
}

statefulset_env_value() {
  local rustfs_test_env_name=$1
  RUSTFS_TEST_ENV_NAME="$rustfs_test_env_name" \
    yq eval '.spec.template.spec.containers[0].env[] | select(.name == strenv(RUSTFS_TEST_ENV_NAME)) | .value' -
}

render_distributed_configmap() {
  helm template rustfs "$CHART_DIR" \
    --namespace rustfs \
    --set secret.rustfs.access_key=test-access-key \
    --set secret.rustfs.secret_key=test-secret-key \
    "$@" |
    awk '
      /^# Source: rustfs\/templates\/configmap.yaml$/ { in_configmap = 1 }
      in_configmap && /^---$/ { exit }
      in_configmap { print }
    '
}

render_server_cert() {
  helm template rustfs "$CHART_DIR" \
    --namespace rustfs \
    --set secret.rustfs.access_key=test-access-key \
    --set secret.rustfs.secret_key=test-secret-key \
    --set mtls.enabled=true \
    "$@" |
    awk '
      /^# Source: rustfs\/templates\/cert-manager-mtls\/04-server-cert.yaml$/ { in_cert = 1 }
      in_cert && /^---$/ { exit }
      in_cert { print }
    '
}

# Browser URLs can differ from both Service addresses and public Ingress hostnames.
check_console_endpoints() {
  local renderer config field
  for renderer in render_chart render_distributed_configmap; do
    config=$("$renderer" --set service.console.publishViaProxy=true)
    if grep -Eq '^  RUSTFS_(CONSOLE_(S3|STS)_ENDPOINT|(CONSOLE_)?CORS_ALLOWED_ORIGINS):' <<<"$config"; then
      echo "Browser endpoints and CORS origins must be explicit" >&2
      return 1
    fi
    config=$("$renderer" \
      --set-string config.rustfs.console_s3_endpoint=https://objects.example:9443/data \
      --set-string config.rustfs.console_sts_endpoint=https://session.example/sts \
      --set-string config.rustfs.cors_allowed_origins=https://console.example \
      --set-string config.rustfs.console_cors_allowed_origins=https://other-console.example)
    for field in \
      'RUSTFS_CONSOLE_S3_ENDPOINT: "https://objects.example:9443/data"' \
      'RUSTFS_CONSOLE_STS_ENDPOINT: "https://session.example/sts"' \
      'RUSTFS_CORS_ALLOWED_ORIGINS: "https://console.example"' \
      'RUSTFS_CONSOLE_CORS_ALLOWED_ORIGINS: "https://other-console.example"'; do
      if ! grep -Fxq "  $field" <<<"$config"; then
        echo "Missing Console configuration in $renderer: $field" >&2
        return 1
      fi
    done
  done
}
check_console_endpoints

# Ingress hostnames are public identities. Each mTLS origin must use its own signed Service DNS name.
for distributed in false true; do
  standalone=true
  if [[ "$distributed" == true ]]; then standalone=false; fi
  origins=$(render_chart --set "mode.distributed.enabled=$distributed" --set "mode.standalone.enabled=$standalone" \
    --set fullnameOverride=origin --set clusterDomain=cluster.corp. --set ingress.className=traefik \
    --set mtls.enabled=true --set service.console.publishViaProxy=true \
    --set "mtls.existingIssuerRef.enabled=$distributed" --set mtls.existingIssuerRef.name=internal \
    --set mtls.existingIssuerRef.kind=Issuer --set mtls.existingIssuerRef.group=cert-manager.io)
  [[ $(grep -c '^  serverName:' <<<"$origins") == 2 ]]
  for service in origin-svc origin-management; do
    transport=origin-transport
    if [[ "$service" == origin-management ]]; then transport=origin-management-transport; fi
    SERVICE="$service" TRANSPORT="$transport" yq eval -e 'select(.kind == "Service" and .metadata.name == strenv(SERVICE)) |
      .metadata.annotations."traefik.ingress.kubernetes.io/service.serversscheme" == "https" and
      .metadata.annotations."traefik.ingress.kubernetes.io/service.serverstransport" == ("rustfs-" + strenv(TRANSPORT) + "@kubernetescrd")' - <<<"$origins" >/dev/null
    SERVICE="$service" TRANSPORT="$transport" yq eval -e 'select(.kind == "ServersTransport" and .metadata.name == strenv(TRANSPORT)) |
      .spec.serverName == (strenv(SERVICE) + ".rustfs.svc.cluster.corp") and .spec.insecureSkipVerify == false and
      (.spec.rootCAs | length) == 1 and .spec.rootCAs[0].secret == "origin-client-tls" and
      (.spec.certificatesSecrets | length) == 1 and .spec.certificatesSecrets[0] == "origin-client-tls"' - <<<"$origins" >/dev/null
    SERVICE="$service" yq eval -e 'select(.kind == "Certificate" and .metadata.name == "origin-server-tls") |
      .spec.dnsNames | contains([strenv(SERVICE) + ".rustfs.svc.cluster.corp"])' - <<<"$origins" >/dev/null
  done
done

private_origins=$(render_chart --set mtls.enabled=true --set ingress.className=traefik)
[[ $(grep -c '^kind: ServersTransport$' <<<"$private_origins") == 1 ]]
yq eval -e 'select(.kind == "Service" and .metadata.name == "rustfs-management") |
  .metadata.annotations."traefik.ingress.kubernetes.io/service.serverstransport" == null' - <<<"$private_origins" >/dev/null

for options in ingress.className=traefik mtls.enabled=true; do
  other_origin=$(render_chart --set "$options" --set service.console.publishViaProxy=true)
  if grep -Eq '^kind: ServersTransport$|traefik.ingress.kubernetes.io/service.serverstransport:' <<<"$other_origin"; then
    echo "Unexpected Traefik mTLS transport with only $options" >&2
    exit 1
  fi
done

# Gateway routes must resolve to the rendered Kubernetes Service without Traefik CRDs.
for gateway_class in traefik contour istio; do
  for distributed in false true; do
    standalone=true
    if [[ "$distributed" == true ]]; then standalone=false; fi
    gateway_output=$(render_chart \
      --set "mode.distributed.enabled=$distributed" \
      --set "mode.standalone.enabled=$standalone" \
      --set gatewayApi.enabled=true \
      --set service.console.publishViaProxy=true \
      --set "gatewayApi.gatewayClass=$gateway_class" \
      --set clusterDomain=cluster.corp. \
      --set fullnameOverride=gateway-test \
      --set service.console.port=19001 \
      --set service.endpoint.port=19000 \
      --set gatewayApi.hostname=console.example.com \
      --set gatewayApi.endpointHostname=s3.example.com \
      --set gatewayApi.existingGateway.name=shared-gateway \
      --set gatewayApi.existingGateway.namespace=gateway-system \
      --set gatewayApi.listeners.https.name=https)
    yq eval -e 'select(.kind == "Service" and .metadata.name == "gateway-test-svc") |
      .metadata.namespace == "rustfs" and
      (.spec.ports | length) == 1 and .spec.ports[0].port == 19000' - <<<"$gateway_output" >/dev/null
    yq eval -e 'select(.kind == "Service" and .metadata.name == "gateway-test-management") |
      .spec.type == "ClusterIP" and (.spec.ports | length) == 1 and
      .spec.ports[0].port == 19001 and .spec.ports[0].targetPort == "console"' - <<<"$gateway_output" >/dev/null
    for route in route endpoint-route; do
      expected_port=19001
      expected_host=console.example.com
      expected_service=gateway-test-management
      if [[ "$route" == endpoint-route ]]; then
        expected_port=19000
        expected_host=s3.example.com
        expected_service=gateway-test-svc
      fi
      ROUTE_NAME="gateway-test-$route" EXPECTED_PORT="$expected_port" EXPECTED_HOST="$expected_host" EXPECTED_SERVICE="$expected_service" \
        yq eval -e 'select(.kind == "HTTPRoute" and .metadata.name == strenv(ROUTE_NAME)) |
          .metadata.namespace == "rustfs" and
          .spec.hostnames[0] == strenv(EXPECTED_HOST) and
          .spec.parentRefs[0].name == "shared-gateway" and
          .spec.parentRefs[0].namespace == "gateway-system" and
          .spec.parentRefs[0].sectionName == "https" and
          .spec.rules[0].matches[0].path.type == "PathPrefix" and
          .spec.rules[0].matches[0].path.value == "/" and
          (.spec.rules[0].backendRefs | length) == 1 and
          .spec.rules[0].backendRefs[0].name == strenv(EXPECTED_SERVICE) and
          .spec.rules[0].backendRefs[0].port == env(EXPECTED_PORT) and
          (.spec.rules[0].backendRefs[0].kind // "Service") == "Service" and
          (.spec.rules[0].backendRefs[0].group // "") == ""' - <<<"$gateway_output" >/dev/null
    done
    if [[ "$gateway_class" == istio ]]; then
      yq eval -e 'select(.kind == "DestinationRule") |
        .spec.host == "gateway-test-management.rustfs.svc.cluster.corp"' - <<<"$gateway_output" >/dev/null
    fi
    if grep -q 'kind: TraefikService' <<<"$gateway_output"; then
      echo "Gateway API must not require a TraefikService CRD" >&2
      exit 1
    fi
  done
done

gateway_default=$(render_chart --set gatewayApi.enabled=true --set service.console.publishViaProxy=true)
yq eval -e 'select(.kind == "HTTPRoute" and .metadata.name == "rustfs-route") |
  .spec.rules[0].backendRefs[0].name == "rustfs-management" and
  .spec.rules[0].backendRefs[0].port == 9001 and
  .spec.parentRefs[0].name == "rustfs-gateway" and
  .spec.parentRefs[0].sectionName == "websecure"' - <<<"$gateway_default" >/dev/null
if grep -q 'name: rustfs-endpoint-route' <<<"$gateway_default"; then
  echo "The S3 route must be opt-in" >&2
  exit 1
fi

gateway_metadata=$(render_chart \
  --set service.console.publishViaProxy=true \
  --set gatewayApi.enabled=true \
  --set gatewayApi.gatewayClass=contour \
  --set gatewayApi.endpointHostname=s3.example.com \
  --set gatewayApi.listeners.tls.enabled=true \
  --set commonLabels.team=storage \
  --set gatewayApi.labels.tier=edge \
  --set gatewayApi.labels.auth=shared \
  --set gatewayApi.annotations.note=shared \
  --set gatewayApi.route.labels.auth=console \
  --set gatewayApi.route.annotations.note=console \
  --set gatewayApi.endpointRoute.labels.auth=s3 \
  --set gatewayApi.endpointRoute.annotations.extra=s3)
yq eval -e 'select(.kind == "HTTPRoute" and .metadata.name == "rustfs-route") |
  .metadata.labels."app.kubernetes.io/name" == "rustfs" and
  .metadata.labels.team == "storage" and
  .metadata.labels.tier == "edge" and
  .metadata.labels.auth == "console" and
  .metadata.annotations."projectcontour.io/upstream-hash-policy" == "cookie" and
  .metadata.annotations.note == "console"' - <<<"$gateway_metadata" >/dev/null
yq eval -e 'select(.kind == "HTTPRoute" and .metadata.name == "rustfs-endpoint-route") |
  .metadata.labels.team == "storage" and
  .metadata.labels.tier == "edge" and
  .metadata.labels.auth == "s3" and
  .metadata.annotations.note == "shared" and
  .metadata.annotations.extra == "s3" and
  (.metadata.annotations | has("projectcontour.io/upstream-hash-policy") | not)' - <<<"$gateway_metadata" >/dev/null
for resource in "HTTPRoute rustfs-redirect" "Gateway rustfs-gateway" "TLSRoute rustfs-tlsroute"; do
  RESOURCE_KIND="${resource% *}" RESOURCE_NAME="${resource#* }" \
    yq eval -e 'select(.kind == strenv(RESOURCE_KIND) and .metadata.name == strenv(RESOURCE_NAME)) |
      .metadata.labels."app.kubernetes.io/name" == "rustfs" and
      .metadata.labels.team == "storage" and
      .metadata.labels.tier == "edge" and
      .metadata.labels.auth == "shared" and
      .metadata.annotations.note == "shared"' - <<<"$gateway_metadata" >/dev/null
done

gateway_no_redirect=$(render_chart --set gatewayApi.enabled=true --set gatewayApi.endpointHostname=s3.example.com --set gatewayApi.httpToHttpsRedirect=false)
if grep -q 'type: RequestRedirect' <<<"$gateway_no_redirect"; then
  echo "Disabling HTTPS redirects must suppress the redirect route" >&2
  exit 1
fi

if render_chart --set gatewayApi.enabled=true --set service.console.publishViaProxy=true --set gatewayApi.endpointHostname=example.rustfs.com >/dev/null 2>&1; then
  echo "Console and S3 routes must not share a hostname" >&2
  exit 1
fi

gateway_disabled=$(render_chart --set gatewayApi.endpointHostname=s3.example.com)
if grep -q 'kind: HTTPRoute' <<<"$gateway_disabled"; then
  echo "Disabling Gateway API must suppress all HTTP routes" >&2
  exit 1
fi

recreate_output=$(render_standalone_deployment --set mode.standalone.strategy.type=Recreate)
grep -q "type: Recreate" <<<"$recreate_output"
if grep -q "rollingUpdate:" <<<"$recreate_output"; then
  echo "Recreate strategy must not render rollingUpdate fields" >&2
  exit 1
fi

rolling_output=$(render_standalone_deployment)
grep -q "type: RollingUpdate" <<<"$rolling_output"
grep -q "rollingUpdate:" <<<"$rolling_output"
grep -Eq '^[[:space:]]*replicas:[[:space:]]*1[[:space:]]*$' <<<"$rolling_output"

scaled_to_zero_output=$(render_standalone_deployment --set replicaCount=0)
grep -Eq '^[[:space:]]*replicas:[[:space:]]*0[[:space:]]*$' <<<"$scaled_to_zero_output"

scanner_config_output=$(render_chart \
  --set config.rustfs.scanner.speed=slow \
  --set config.rustfs.scanner.delay=30 \
  --set config.rustfs.scanner.max_wait_secs=15 \
  --set config.rustfs.scanner.cycle_secs=3600 \
  --set config.rustfs.scanner.start_delay_secs=60 \
  --set config.rustfs.scanner.cycle_max_duration_secs=1800 \
  --set config.rustfs.scanner.cycle_max_objects=0 \
  --set config.rustfs.scanner.cycle_max_directories=100000 \
  --set config.rustfs.scanner.bitrot_cycle_secs=0 \
  --set config.rustfs.scanner.idle_mode=false \
  --set config.rustfs.scanner.cache_save_timeout_secs=30 \
  --set config.rustfs.scanner.recovery_backoff_cap_secs=1200 \
  --set config.rustfs.scanner.max_concurrent_set_scans=2 \
  --set config.rustfs.scanner.max_concurrent_disk_scans=1 \
  --set config.rustfs.scanner.walkers_per_disk=2 \
  --set config.rustfs.scanner.yield_every_n_objects=128 \
  --set config.rustfs.scanner.alert_excess_versions=100 \
  --set config.rustfs.scanner.alert_excess_version_size=1099511627776 \
  --set config.rustfs.scanner.alert_excess_folders=65538)
grep -q 'RUSTFS_SCANNER_SPEED: "slow"' <<<"$scanner_config_output"
grep -q 'RUSTFS_SCANNER_DELAY: "30"' <<<"$scanner_config_output"
grep -q 'RUSTFS_SCANNER_MAX_WAIT_SECS: "15"' <<<"$scanner_config_output"
grep -q 'RUSTFS_SCANNER_CYCLE: "3600"' <<<"$scanner_config_output"
grep -q 'RUSTFS_SCANNER_START_DELAY_SECS: "60"' <<<"$scanner_config_output"
grep -q 'RUSTFS_SCANNER_CYCLE_MAX_DURATION_SECS: "1800"' <<<"$scanner_config_output"
grep -q 'RUSTFS_SCANNER_CYCLE_MAX_OBJECTS: "0"' <<<"$scanner_config_output"
grep -q 'RUSTFS_SCANNER_CYCLE_MAX_DIRECTORIES: "100000"' <<<"$scanner_config_output"
grep -q 'RUSTFS_SCANNER_BITROT_CYCLE_SECS: "0"' <<<"$scanner_config_output"
grep -q 'RUSTFS_SCANNER_IDLE_MODE: "false"' <<<"$scanner_config_output"
grep -q 'RUSTFS_SCANNER_CACHE_SAVE_TIMEOUT_SECS: "30"' <<<"$scanner_config_output"
grep -q 'RUSTFS_SCANNER_RECOVERY_BACKOFF_CAP_SECS: "1200"' <<<"$scanner_config_output"
grep -q 'RUSTFS_SCANNER_MAX_CONCURRENT_SET_SCANS: "2"' <<<"$scanner_config_output"
grep -q 'RUSTFS_SCANNER_MAX_CONCURRENT_DISK_SCANS: "1"' <<<"$scanner_config_output"
grep -q 'RUSTFS_SCANNER_WALKERS_PER_DISK: "2"' <<<"$scanner_config_output"
grep -q 'RUSTFS_SCANNER_YIELD_EVERY_N_OBJECTS: "128"' <<<"$scanner_config_output"
grep -q 'RUSTFS_SCANNER_ALERT_EXCESS_VERSIONS: "100"' <<<"$scanner_config_output"
grep -q 'RUSTFS_SCANNER_ALERT_EXCESS_VERSION_SIZE: "1099511627776"' <<<"$scanner_config_output"
grep -q 'RUSTFS_SCANNER_ALERT_EXCESS_FOLDERS: "65538"' <<<"$scanner_config_output"

replication_upload_output=$(render_chart --set-string config.rustfs.replication.max_uploads_per_endpoint=4)
grep -q 'RUSTFS_REPLICATION_MAX_UPLOADS_PER_ENDPOINT: "4"' <<<"$replication_upload_output"
# 0 turns the adaptive limit off, so it must reach the server, unlike an empty value.
replication_upload_output=$(render_chart --set config.rustfs.replication.max_uploads_per_endpoint=0)
grep -q 'RUSTFS_REPLICATION_MAX_UPLOADS_PER_ENDPOINT: "0"' <<<"$replication_upload_output"
if grep -q 'RUSTFS_REPLICATION_MAX_UPLOADS_PER_ENDPOINT' <<<"$(render_chart)"; then
  echo "RUSTFS_REPLICATION_MAX_UPLOADS_PER_ENDPOINT must not be rendered by default" >&2
  exit 1
fi

target_store_output=$(render_chart --set config.rustfs.target_store_dir=/data/rustfs0/.rustfs)
grep -q 'RUSTFS_TARGET_STORE_DIR: "/data/rustfs0/.rustfs"' <<<"$target_store_output"
if grep -q 'RUSTFS_TARGET_STORE_DIR' <<<"$(render_chart)"; then
  echo "RUSTFS_TARGET_STORE_DIR must not be rendered by default" >&2
  exit 1
fi

# Fail-closed credential checks. Rendering must fail when no credentials,
# existingSecret, or allowInsecureDefaults override is supplied.
default_render_status=0
helm template rustfs "$CHART_DIR" \
  --namespace rustfs \
  --set mode.distributed.enabled=false \
  --set mode.standalone.enabled=true \
  >/dev/null 2>&1 || default_render_status=$?
if [[ $default_render_status -eq 0 ]]; then
  echo "Default credentials must fail to render without an explicit override" >&2
  exit 1
fi

# Rendering must also fail if someone re-supplies the well-known defaults.
default_creds_status=0
helm template rustfs "$CHART_DIR" \
  --namespace rustfs \
  --set mode.distributed.enabled=false \
  --set mode.standalone.enabled=true \
  --set secret.rustfs.access_key=rustfsadmin \
  --set secret.rustfs.secret_key=rustfsadmin \
  >/dev/null 2>&1 || default_creds_status=$?
if [[ $default_creds_status -eq 0 ]]; then
  echo "Setting the well-known defaults must fail without allowInsecureDefaults" >&2
  exit 1
fi

# allowInsecureDefaults=true must succeed and emit the dev creds.
insecure_output=$(helm template rustfs "$CHART_DIR" \
  --namespace rustfs \
  --set mode.distributed.enabled=false \
  --set mode.standalone.enabled=true \
  --set secret.allowInsecureDefaults=true)
expected_b64=$(printf 'rustfsadmin' | base64)
if ! grep -q "RUSTFS_ACCESS_KEY: \"$expected_b64\"" <<<"$insecure_output"; then
  echo "allowInsecureDefaults=true must emit the well-known dev access key" >&2
  exit 1
fi

# existingSecret must skip rendering the chart-managed Secret entirely.
existing_output=$(helm template rustfs "$CHART_DIR" \
  --namespace rustfs \
  --set mode.distributed.enabled=false \
  --set mode.standalone.enabled=true \
  --set secret.existingSecret=my-existing-secret)
if grep -q "RUSTFS_ACCESS_KEY:" <<<"$existing_output"; then
  echo "existingSecret must suppress chart-managed Secret rendering" >&2
  exit 1
fi

# Issue #16: rotating the credentials Secret must change the pod template
# checksum in both workload modes so Helm triggers a rollout.
standalone_checksum=$(render_standalone_deployment |
  yq eval '.spec.template.metadata.annotations["checksum/secret"]' -)
standalone_rotated_access=$(render_standalone_deployment \
  --set secret.rustfs.access_key=rotated-access-key |
  yq eval '.spec.template.metadata.annotations["checksum/secret"]' -)
standalone_rotated_secret=$(render_standalone_deployment \
  --set secret.rustfs.secret_key=rotated-secret-key |
  yq eval '.spec.template.metadata.annotations["checksum/secret"]' -)
if [[ -z "$standalone_checksum" || "$standalone_checksum" == "null" ]]; then
  echo "Standalone pods must carry a checksum/secret annotation" >&2
  exit 1
fi
if [[ "$standalone_checksum" == "$standalone_rotated_access" ||
      "$standalone_checksum" == "$standalone_rotated_secret" ]]; then
  echo "Standalone checksum/secret must change when credentials rotate" >&2
  exit 1
fi

distributed_checksum=$(render_distributed_statefulset |
  yq eval '.spec.template.metadata.annotations["checksum/secret"]' -)
distributed_rotated_access=$(render_distributed_statefulset \
  --set secret.rustfs.access_key=rotated-access-key |
  yq eval '.spec.template.metadata.annotations["checksum/secret"]' -)
distributed_rotated_secret=$(render_distributed_statefulset \
  --set secret.rustfs.secret_key=rotated-secret-key |
  yq eval '.spec.template.metadata.annotations["checksum/secret"]' -)
if [[ -z "$distributed_checksum" || "$distributed_checksum" == "null" ]]; then
  echo "Distributed pods must carry a checksum/secret annotation" >&2
  exit 1
fi
if [[ "$distributed_checksum" == "$distributed_rotated_access" ||
      "$distributed_checksum" == "$distributed_rotated_secret" ]]; then
  echo "Distributed checksum/secret must change when credentials rotate" >&2
  exit 1
fi

standalone_annotated=$(render_standalone_deployment \
  --set-json 'podAnnotations={"storage.example.com/team":"platform"}')
standalone_custom_annotation=$(
  yq eval '.spec.template.metadata.annotations["storage.example.com/team"]' - <<<"$standalone_annotated"
)
standalone_annotated_checksum=$(
  yq eval '.spec.template.metadata.annotations["checksum/secret"]' - <<<"$standalone_annotated"
)
if [[ "$standalone_custom_annotation" != "platform" ||
      -z "$standalone_annotated_checksum" ||
      "$standalone_annotated_checksum" == "null" ]]; then
  echo "Standalone podAnnotations must be preserved alongside checksum/secret" >&2
  exit 1
fi

distributed_annotated=$(render_distributed_statefulset \
  --set-json 'podAnnotations={"storage.example.com/team":"platform"}')
distributed_custom_annotation=$(
  yq eval '.spec.template.metadata.annotations["storage.example.com/team"]' - <<<"$distributed_annotated"
)
distributed_annotated_checksum=$(
  yq eval '.spec.template.metadata.annotations["checksum/secret"]' - <<<"$distributed_annotated"
)
if [[ "$distributed_custom_annotation" != "platform" ||
      -z "$distributed_annotated_checksum" ||
      "$distributed_annotated_checksum" == "null" ]]; then
  echo "Distributed podAnnotations must be preserved alongside checksum/secret" >&2
  exit 1
fi

existing_checksum=$(render_standalone_deployment \
  --set secret.existingSecret=my-existing-secret |
  yq eval '.spec.template.metadata.annotations["checksum/secret"]' -)
existing_other_checksum=$(render_standalone_deployment \
  --set secret.existingSecret=other-existing-secret |
  yq eval '.spec.template.metadata.annotations["checksum/secret"]' -)
if [[ -z "$existing_checksum" || "$existing_checksum" == "null" ||
      "$existing_checksum" == "$existing_other_checksum" ]]; then
  echo "existingSecret pods must carry a checksum tied to the selected Secret" >&2
  exit 1
fi

# Partial-default credentials (one key set to the well-known default) must
# fail rendering even when the other key is non-default.
partial_default_status=0
helm template rustfs "$CHART_DIR" \
  --namespace rustfs \
  --set mode.distributed.enabled=false \
  --set mode.standalone.enabled=true \
  --set secret.rustfs.access_key=rustfsadmin \
  --set secret.rustfs.secret_key=some-other-secret \
  >/dev/null 2>&1 || partial_default_status=$?
if [[ $partial_default_status -eq 0 ]]; then
  echo "Partial-default credentials (access_key=rustfsadmin) must fail rendering" >&2
  exit 1
fi

# Partial-empty credentials (only one of the two keys set) must fail rendering
# even when allowInsecureDefaults=true — never silently auto-fill a single
# missing key with the well-known default.
partial_empty_status=0
helm template rustfs "$CHART_DIR" \
  --namespace rustfs \
  --set mode.distributed.enabled=false \
  --set mode.standalone.enabled=true \
  --set secret.allowInsecureDefaults=true \
  --set secret.rustfs.access_key=user-supplied-access-key \
  >/dev/null 2>&1 || partial_empty_status=$?
if [[ $partial_empty_status -eq 0 ]]; then
  echo "Partial-empty credentials (only access_key set) must fail rendering" >&2
  exit 1
fi

# The Vault KMS token is a credential: it must be rendered into a Secret and must never
# reach the config ConfigMap, which is readable by anyone allowed to get ConfigMaps.
kms_token="CS_TEST_SECRET_DO_NOT_LOG"
kms_values=(
  --set config.rustfs.kms.enabled=true
  --set config.rustfs.kms.type=vault
  --set config.rustfs.kms.vault.vault_backend=vault-kv2
  --set config.rustfs.kms.vault.vault_address=http://vault.rustfs.svc:8200
  --set "config.rustfs.kms.vault.vault_token=$kms_token"
  --set config.rustfs.kms.vault.default_key=test-key
)

kms_configmap=$(render_distributed_configmap "${kms_values[@]}")
if grep -q 'RUSTFS_KMS_VAULT_TOKEN' <<<"$kms_configmap"; then
  echo "The Vault KMS token must not be rendered into the ConfigMap" >&2
  exit 1
fi
if ! grep -q 'RUSTFS_KMS_VAULT_ADDRESS' <<<"$kms_configmap"; then
  echo "Non-secret KMS settings must stay in the ConfigMap" >&2
  exit 1
fi

kms_full=$(helm template rustfs "$CHART_DIR" \
  --namespace rustfs \
  --set secret.rustfs.access_key=test-access-key \
  --set secret.rustfs.secret_key=test-secret-key \
  "${kms_values[@]}")
if grep -q "$kms_token" <<<"$kms_full"; then
  echo "The Vault KMS token must never appear in plaintext in any rendered manifest" >&2
  exit 1
fi
expected_kms_token_b64=$(printf '%s' "$kms_token" | base64)
if ! grep -q "RUSTFS_KMS_VAULT_TOKEN: \"$expected_kms_token_b64\"" <<<"$kms_full"; then
  echo "The Vault KMS token must be rendered into a Secret" >&2
  exit 1
fi

kms_statefulset=$(render_distributed_statefulset "${kms_values[@]}")
if ! grep -q 'name: rustfs-kms-secret' <<<"$kms_statefulset"; then
  echo "The distributed StatefulSet must consume the KMS Secret via envFrom" >&2
  exit 1
fi

kms_deployment=$(render_standalone_deployment "${kms_values[@]}")
if ! grep -q 'name: rustfs-kms-secret' <<<"$kms_deployment"; then
  echo "The standalone Deployment must consume the KMS Secret via envFrom" >&2
  exit 1
fi

# Without a configured token no KMS Secret is rendered and nothing references it.
no_kms_output=$(helm template rustfs "$CHART_DIR" \
  --namespace rustfs \
  --set secret.rustfs.access_key=test-access-key \
  --set secret.rustfs.secret_key=test-secret-key)
if grep -q 'kms-secret' <<<"$no_kms_output"; then
  echo "No KMS Secret must be rendered when no Vault token is configured" >&2
  exit 1
fi

command -v yq >/dev/null 2>&1 || { echo "yq is required for extra-volumes structural tests" >&2; exit 1; }

# Structural helpers: verify wiring at the right YAML paths, not just string presence.
assert_extra_volumes_wired() {
  local output="$1" label="$2"

  if ! yq eval '.spec.template.spec.volumes[].name' - <<<"$output" | grep "^ca-bundle$" >/dev/null; then
    echo "ca-bundle not found in spec.template.spec.volumes of $label" >&2
    exit 1
  fi

  local mount_path
  mount_path=$(yq eval '.spec.template.spec.containers[0].volumeMounts[] | select(.name == "ca-bundle") | .mountPath' - <<<"$output")
  if [[ "$mount_path" != "/etc/ssl/certs/ca.crt" ]]; then
    echo "ca-bundle mountPath in containers[0] is '$mount_path', expected /etc/ssl/certs/ca.crt in $label" >&2
    exit 1
  fi

  if yq eval '.spec.template.spec.initContainers[].volumeMounts[].name' - <<<"$output" | grep "^ca-bundle$" >/dev/null; then
    echo "ca-bundle must not appear in initContainers volumeMounts of $label" >&2
    exit 1
  fi
}

assert_extra_volumes_absent() {
  local output="$1" label="$2"
  if yq eval '.spec.template.spec.volumes[].name' - <<<"$output" | grep "^ca-bundle$" >/dev/null; then
    echo "ca-bundle must not appear in spec.template.spec.volumes of $label with empty extraVolumes" >&2
    exit 1
  fi
}

# extraVolumes/extraVolumeMounts: structural placement in standalone Deployment.
standalone_extra_output=$(render_standalone_deployment \
  --set 'extraVolumes[0].name=ca-bundle' \
  --set 'extraVolumes[0].configMap.name=ca-bundle' \
  --set 'extraVolumeMounts[0].name=ca-bundle' \
  --set 'extraVolumeMounts[0].mountPath=/etc/ssl/certs/ca.crt' \
  --set 'extraVolumeMounts[0].subPath=ca.crt')
assert_extra_volumes_wired "$standalone_extra_output" "standalone Deployment"

# Empty extraVolumes must not inject ca-bundle into standalone Deployment volumes.
standalone_default_output=$(render_standalone_deployment)
assert_extra_volumes_absent "$standalone_default_output" "standalone Deployment"

# extraVolumes/extraVolumeMounts: structural placement in distributed StatefulSet.
distributed_extra_output=$(render_distributed_statefulset \
  --set 'extraVolumes[0].name=ca-bundle' \
  --set 'extraVolumes[0].configMap.name=ca-bundle' \
  --set 'extraVolumeMounts[0].name=ca-bundle' \
  --set 'extraVolumeMounts[0].mountPath=/etc/ssl/certs/ca.crt' \
  --set 'extraVolumeMounts[0].subPath=ca.crt')
assert_extra_volumes_wired "$distributed_extra_output" "distributed StatefulSet"

# Empty extraVolumes must not inject ca-bundle into distributed StatefulSet volumes.
distributed_default_output=$(render_distributed_statefulset)
assert_extra_volumes_absent "$distributed_default_output" "distributed StatefulSet"

assert_tmp_empty_dir() {
  local manifest="$1" size_limit="${2:-}"
  if ! EXPECTED_LIMIT="$size_limit" yq -e '
    .spec.template.spec as $pod | $pod.containers[0] as $app |
    [$app.volumeMounts[] | select(.mountPath == "/tmp")] as $mounts |
    [$pod.volumes[] | select(.name == $mounts[0].name)] as $volumes |
    (
      ($app.securityContext.readOnlyRootFilesystem == true) and
      (($mounts | length) == 1) and (($mounts[0].readOnly // false) == false) and
      (($volumes | length) == 1) and ($volumes[0] | has("emptyDir")) and
      (($volumes[0].emptyDir.medium // "") == "") and
      (($volumes[0].emptyDir.sizeLimit // "") == strenv(EXPECTED_LIMIT))
    )
  ' - <<<"$manifest" >/dev/null; then
    echo "$(yq '.kind' - <<<"$manifest") needs one writable /tmp emptyDir with sizeLimit '$size_limit'" >&2
    exit 1
  fi
}

assert_tmp_empty_dir "$standalone_default_output"
assert_tmp_empty_dir "$distributed_default_output"
for render in render_standalone_deployment render_distributed_statefulset; do
  custom_tmp=$("$render" --set-json 'extraVolumes=[{"name":"tmp","emptyDir":{"sizeLimit":"2Gi"}}]' \
    --set-json 'extraVolumeMounts=[{"name":"tmp","mountPath":"/tmp"}]')
  assert_tmp_empty_dir "$custom_tmp" 2Gi

  name_in_use=$("$render" --set 'extraVolumes[0].name=rustfs-tmp,extraVolumes[0].configMap.name=settings' \
    --set 'extraVolumeMounts[0].name=rustfs-tmp,extraVolumeMounts[0].mountPath=/etc/settings')
  assert_tmp_empty_dir "$name_in_use"

  logs_at_tmp=$("$render" --set config.rustfs.obs_log_directory=/tmp)
  yq -e '[.spec.template.spec.containers[0].volumeMounts[] | select(.mountPath == "/tmp") | .name] | join(",") == "logs"' \
    - <<<"$logs_at_tmp" >/dev/null
done

# clusterDomain (issue #3857): a custom Kubernetes cluster domain must flow into
# the RUSTFS_VOLUMES FQDN and mTLS server cert SANs, defaulting to cluster.local.
volumes_default=$(render_distributed_configmap | grep 'RUSTFS_VOLUMES:' || true)
if ! grep -q 'svc\.cluster\.local' <<<"$volumes_default"; then
  echo "Default RUSTFS_VOLUMES must use svc.cluster.local" >&2
  exit 1
fi

volumes_custom=$(render_distributed_configmap --set clusterDomain=cluster.internal | grep 'RUSTFS_VOLUMES:' || true)
if ! grep -q 'svc\.cluster\.internal' <<<"$volumes_custom"; then
  echo "Custom clusterDomain must appear in the RUSTFS_VOLUMES FQDN" >&2
  exit 1
fi
if grep -q 'cluster\.local' <<<"$volumes_custom"; then
  echo "Custom clusterDomain must fully replace cluster.local in RUSTFS_VOLUMES" >&2
  exit 1
fi

# An explicit config.rustfs.volumes stays authoritative regardless of clusterDomain.
volumes_explicit=$(render_distributed_configmap \
  --set config.rustfs.volumes=http://example.test/data \
  --set clusterDomain=cluster.internal | grep 'RUSTFS_VOLUMES:' || true)
if ! grep -q 'RUSTFS_VOLUMES: "http://example.test/data"' <<<"$volumes_explicit"; then
  echo "Explicit config.rustfs.volumes must remain authoritative regardless of clusterDomain" >&2
  exit 1
fi

# A dot-only clusterDomain must fall back to cluster.local instead of an empty domain.
volumes_dots=$(render_distributed_configmap --set clusterDomain=. | grep 'RUSTFS_VOLUMES:' || true)
if ! grep -q 'svc\.cluster\.local' <<<"$volumes_dots"; then
  echo "Dot-only clusterDomain must fall back to cluster.local in RUSTFS_VOLUMES" >&2
  exit 1
fi

# mTLS server certificate SANs must honor clusterDomain too.
cert_default=$(render_server_cert)
if ! grep -q 'svc\.cluster\.local"' <<<"$cert_default"; then
  echo "Default mTLS server cert SANs must use svc.cluster.local" >&2
  exit 1
fi
if grep -q 'example\.rustfs\.com' <<<"$cert_default"; then
  echo "mTLS server cert SANs must not include the default external ingress host" >&2
  exit 1
fi

cert_external_host=$(render_server_cert --set ingress.hosts[0].host=storage.example.test)
if grep -q 'storage\.example\.test' <<<"$cert_external_host"; then
  echo "mTLS server cert SANs must not include custom external ingress hosts" >&2
  exit 1
fi

cert_custom=$(render_server_cert --set clusterDomain=cluster.internal)
if ! grep -q 'svc\.cluster\.internal"' <<<"$cert_custom"; then
  echo "Custom clusterDomain must appear in mTLS server cert SANs" >&2
  exit 1
fi
if grep -q 'svc\.cluster\.local"' <<<"$cert_custom"; then
  echo "Custom clusterDomain must fully replace cluster.local in mTLS server cert SANs" >&2
  exit 1
fi

# Legacy topology compatibility: default replicaCount=4 (no drivesPerNode set)
# must render the old 4x4 PVC names (data-rustfs-0 .. data-rustfs-3).
legacy_four_by_four=$(render_distributed_statefulset)
for i in 0 1 2 3; do
  if ! grep -q "name: data-rustfs-${i}" <<<"$legacy_four_by_four"; then
    echo "Legacy 4x4 topology must contain PVC data-rustfs-${i}" >&2
    exit 1
  fi
done
if grep -q "name: data$" <<<"$legacy_four_by_four"; then
  echo "Legacy 4x4 topology must NOT contain a single 'data' PVC" >&2
  exit 1
fi

# Legacy topology compatibility: replicaCount=16 (no drivesPerNode set)
# must render a single 'data' PVC (old 16x1 behaviour).
legacy_sixteen_by_one=$(render_distributed_statefulset --set replicaCount=16)
if ! grep -q "name: data$" <<<"$legacy_sixteen_by_one"; then
  echo "Legacy 16x1 topology must contain a single 'data' PVC" >&2
  exit 1
fi
if grep -q "name: data-rustfs-" <<<"$legacy_sixteen_by_one"; then
  echo "Legacy 16x1 topology must NOT contain data-rustfs-* PVCs" >&2
  exit 1
fi

# Generic topology: explicit replicaCount=8 drivesPerNode=2 must render
# exactly two PVCs per pod.
generic_eight_by_two=$(render_distributed_statefulset --set replicaCount=8 --set drivesPerNode=2)
for i in 0 1; do
  if ! grep -q "name: data-rustfs-${i}" <<<"$generic_eight_by_two"; then
    echo "Generic 8x2 topology must contain PVC data-rustfs-${i}" >&2
    exit 1
  fi
done
if grep -q "name: data$" <<<"$generic_eight_by_two"; then
  echo "Generic 8x2 topology must NOT contain a single 'data' PVC" >&2
  exit 1
fi

# Issue #8665: an empty storageclass.dataStorageSize means the drives come from
# extraVolumes/extraVolumeMounts, so no data PVC templates, no data mounts and
# no empty `storage:` request may be rendered. The logs PVC is unaffected.
jbod_extra_volumes='[{"name":"disk0","hostPath":{"path":"/mnt/disk0"}},{"name":"disk1","hostPath":{"path":"/mnt/disk1"}}]'
jbod_extra_mounts='[{"name":"disk0","mountPath":"/data/rustfs0"},{"name":"disk1","mountPath":"/data/rustfs1"}]'
jbod_statefulset=$(render_distributed_statefulset \
  --set replicaCount=3 \
  --set drivesPerNode=2 \
  --set storageclass.dataStorageSize= \
  --set-json "extraVolumes=${jbod_extra_volumes}" \
  --set-json "extraVolumeMounts=${jbod_extra_mounts}")
if grep -Eq 'name: data(-rustfs-[0-9]+)?$' <<<"$jbod_statefulset"; then
  echo "Empty dataStorageSize must not render data PVC templates or data volume mounts" >&2
  exit 1
fi
if grep -Eq 'storage:[[:space:]]*$' <<<"$jbod_statefulset"; then
  echo "Empty dataStorageSize must not render an empty storage request" >&2
  exit 1
fi
if grep -Eq 'DRIVES_PER_NODE|mkdir -p /data' <<<"$jbod_statefulset"; then
  echo "Empty dataStorageSize must not initialize data directories in the init container" >&2
  exit 1
fi
if ! grep -Fq 'mountPath: /data/rustfs1' <<<"$jbod_statefulset" || ! grep -Fq 'path: /mnt/disk1' <<<"$jbod_statefulset"; then
  echo "Empty dataStorageSize must keep user-supplied extraVolumes and extraVolumeMounts" >&2
  exit 1
fi
if ! grep -Eq '^[[:space:]]+name: logs$' <<<"$jbod_statefulset"; then
  echo "Empty dataStorageSize must not affect the logs PVC" >&2
  exit 1
fi

# With neither data nor logs PVCs there is nothing to claim or initialize.
jbod_no_pvc_statefulset=$(render_distributed_statefulset \
  --set replicaCount=3 \
  --set drivesPerNode=2 \
  --set storageclass.dataStorageSize= \
  --set config.rustfs.obs_log_directory=)
for absent_key in volumeClaimTemplates initContainers; do
  if grep -Fq "${absent_key}:" <<<"$jbod_no_pvc_statefulset"; then
    echo "StatefulSet without data or logs PVCs must not render ${absent_key}" >&2
    exit 1
  fi
done

# A pool may disable its data PVCs independently of the other pools.
pools_mixed=$(helm template rustfs "$CHART_DIR" \
  --namespace rustfs \
  --set secret.rustfs.access_key=test-access-key \
  --set secret.rustfs.secret_key=test-secret-key \
  --set pools.enabled=true \
  --set-json 'pools.list=[{},{"storageclass":{"dataStorageSize":""}}]')
if grep -Eq 'storage:[[:space:]]*$' <<<"$pools_mixed"; then
  echo "A pool with empty dataStorageSize must not render an empty storage request" >&2
  exit 1
fi
statefulset_named() {
  awk -v metadata_name="$1" '
    function flush() {
      if (doc ~ /kind: StatefulSet/ && index(doc, "\n  name: " metadata_name "\n") > 0) printf "%s", doc
      doc = ""
    }
    /^---$/ { flush(); next }
    { doc = doc "\n" $0 }
    END { flush() }
  '
}
pool0_statefulset=$(statefulset_named rustfs <<<"$pools_mixed")
pool1_statefulset=$(statefulset_named rustfs-pool1 <<<"$pools_mixed")
if ! grep -Eq 'name: data-rustfs-0$' <<<"$pool0_statefulset"; then
  echo "A pool that keeps dataStorageSize must still render its data PVC templates" >&2
  exit 1
fi
if [[ -z "$pool1_statefulset" ]] || grep -Eq 'name: data(-rustfs-[0-9]+)?$' <<<"$pool1_statefulset"; then
  echo "A pool with empty dataStorageSize must not render data PVC templates or mounts" >&2
  exit 1
fi

# Standalone mode: no data PVC and no data volume unless an existing claim is named.
standalone_jbod=$(render_chart --set storageclass.dataStorageSize=)
if grep -Eq 'rustfs-data$|storage:[[:space:]]*$' <<<"$standalone_jbod"; then
  echo "Standalone mode with empty dataStorageSize must not render a data PVC" >&2
  exit 1
fi
if grep -Eq '^[[:space:]]+- name: data$|mountPath: /data$' <<<"$standalone_jbod"; then
  echo "Standalone mode with empty dataStorageSize must not mount a data volume" >&2
  exit 1
fi
standalone_jbod_claim=$(render_chart \
  --set storageclass.dataStorageSize= \
  --set mode.standalone.existingClaim.dataClaim=existing-data)
if ! grep -Fq 'claimName: existing-data' <<<"$standalone_jbod_claim"; then
  echo "Standalone existingClaim.dataClaim must still mount when dataStorageSize is empty" >&2
  exit 1
fi

# Issue #5416's exact three-node, one-drive topology must render all three
# ordinal hosts while each StatefulSet pod receives its own explicit anchor.
three_by_one_configmap=$(render_distributed_configmap --set replicaCount=3 --set drivesPerNode=1)
if ! grep -Fq 'RUSTFS_VOLUMES: "http://rustfs-{0...2}.rustfs-headless.rustfs.svc.cluster.local:9000/data"' <<<"$three_by_one_configmap"; then
  echo "Three-node topology must render ordinals 0 through 2 in RUSTFS_VOLUMES" >&2
  exit 1
fi
# The distributed init container only prepares directories. Peer DNS or TCP
# availability must not gate the RustFS process from applying its own quorum
# checks. The deprecated timeout remains accepted but is not rendered.
distributed_startup=$(render_distributed_statefulset \
  --set replicaCount=3 \
  --set drivesPerNode=1 \
  --set startupWaitTimeoutSeconds=0)
for removed_gate in nslookup 'nc -z' wait_for_peer STARTUP_WAIT_TIMEOUT_SECONDS ENDPOINT_PORT; do
  if grep -Fq "$removed_gate" <<<"$distributed_startup"; then
    echo "Distributed init must not contain the removed peer gate: $removed_gate" >&2
    exit 1
  fi
done
if ! grep -Fq 'mkdir -p /data/rustfs$i' <<<"$distributed_startup"; then
  echo "Distributed init must keep per-drive directory initialization" >&2
  exit 1
fi
if ! grep -Eq '^[[:space:]]+mkdir -p /data$' <<<"$distributed_startup"; then
  echo "Distributed init must keep single-drive directory initialization" >&2
  exit 1
fi

# Chart-generated volumes use the Downward API pod name to construct the exact
# endpoint hostname. Order is load-bearing because Kubernetes only expands
# environment references that were defined earlier in the env list.
generated_env_names=$(statefulset_env_names <<<"$distributed_startup")
if [[ "$generated_env_names" != "RUSTFS_CHART_POD_NAME RUSTFS_LOCAL_ENDPOINT_HOST" ]]; then
  echo "Unexpected generated topology env order: $generated_env_names" >&2
  exit 1
fi

pod_name_field=$(yq eval '.spec.template.spec.containers[0].env[] | select(.name == "RUSTFS_CHART_POD_NAME") | .valueFrom.fieldRef.fieldPath' - <<<"$distributed_startup")
local_endpoint_host=$(statefulset_env_value RUSTFS_LOCAL_ENDPOINT_HOST <<<"$distributed_startup")
if [[ "$pod_name_field" != "metadata.name" ]]; then
  echo "Generated topology must source RUSTFS_CHART_POD_NAME from the Downward API" >&2
  exit 1
fi
if [[ "$local_endpoint_host" != '$(RUSTFS_CHART_POD_NAME).rustfs-headless.rustfs.svc.cluster.local' ]]; then
  echo "Unexpected generated RUSTFS_LOCAL_ENDPOINT_HOST: $local_endpoint_host" >&2
  exit 1
fi

# Non-default release identity, namespace, cluster domain, mTLS, and endpoint
# port must compose into one generated topology without restoring peer gates.
nondefault_generated=$(helm template tenant "$CHART_DIR" \
  --namespace object-storage \
  --set secret.rustfs.access_key=test-access-key \
  --set secret.rustfs.secret_key=test-secret-key \
  --set clusterDomain=cluster.corp \
  --set mtls.enabled=true \
  --set service.endpoint.port=9443 \
  --set config.rustfs.address=:9443)
nondefault_statefulset=$(awk '
  /^# Source: rustfs\/templates\/statefulset.yaml$/ { in_statefulset = 1 }
  in_statefulset && /^---$/ { exit }
  in_statefulset { print }
' <<<"$nondefault_generated")
nondefault_local_host=$(statefulset_env_value RUSTFS_LOCAL_ENDPOINT_HOST <<<"$nondefault_statefulset")
nondefault_namespace=$(yq eval '.metadata.namespace' - <<<"$nondefault_statefulset")
nondefault_endpoint_port=$(yq eval '.spec.template.spec.containers[0].ports[] | select(.name == "endpoint") | .containerPort' - <<<"$nondefault_statefulset")
mtls_liveness_port=$(yq eval '.spec.template.spec.containers[0].livenessProbe.tcpSocket.port' - <<<"$nondefault_statefulset")
if [[ "$nondefault_local_host" != '$(RUSTFS_CHART_POD_NAME).tenant-rustfs-headless.object-storage.svc.cluster.corp' ]]; then
  echo "Combined generated topology produced an unexpected local endpoint host: $nondefault_local_host" >&2
  exit 1
fi
if [[ "$nondefault_namespace" != "object-storage" || "$nondefault_endpoint_port" != "9443" ]]; then
  echo "Combined generated topology must retain its namespace and custom endpoint port" >&2
  exit 1
fi
if [[ "$mtls_liveness_port" != 9443 ]]; then
  echo "mTLS liveness must check the listener independently of certificate validity" >&2
  exit 1
fi
tls_probe_prefix='["/bin/sh","-ec","status=$(curl \"$@\") && [ \"$status\" = 200 ]","--","--disable","--noproxy","*","--fail","--silent","--show-error","--output","/dev/null","--write-out","%{http_code}","--max-time","3"'
mtls_probe_identity=',"--cacert","/opt/tls/ca.crt","--cert","/opt/tls/client_cert.pem","--key","/opt/tls/client_key.pem"'
mtls_deployment=$(render_standalone_deployment --set mtls.enabled=true --set-string config.rustfs.console_enable=false \
  --set service.endpoint.port=9443 --set config.rustfs.address=:9443)
for workload in "$mtls_deployment" "$nondefault_statefulset"; do
  mtls_readiness_command=$(yq eval '.spec.template.spec.containers[0].readinessProbe.exec.command | @json' - <<<"$workload")
  if [[ "$mtls_readiness_command" != "$tls_probe_prefix$mtls_probe_identity"',"https://127.0.0.1:9443/health/ready"]' ]]; then
    echo "mTLS readiness must validate TLS on the local data listener: $mtls_readiness_command" >&2
    exit 1
  fi
done
yq eval -e 'select(.kind == "Certificate" and .metadata.name == "tenant-rustfs-server-tls") |
  (.spec.ipAddresses | contains(["127.0.0.1"])) and
  (.spec.dnsNames | contains(["tenant-rustfs-svc.object-storage.svc.cluster.corp"]))' - <<<"$nondefault_generated" >/dev/null

test_hook='select(.kind == "Pod" and .metadata.annotations."helm.sh/hook" == "test")'
mtls_hook_command=$(yq eval "$test_hook | .spec.containers[0].command | @json" - <<<"$nondefault_generated")
tls_hook_retry=',"--retry","3","--retry-connrefused","--retry-max-time","8"'
if [[ "$mtls_hook_command" != "$tls_probe_prefix$tls_hook_retry$mtls_probe_identity"',"https://tenant-rustfs-svc.object-storage.svc.cluster.corp:9443/health"]' ]]; then
  echo "mTLS Helm test must validate the data Service certificate and bound retries: $mtls_hook_command" >&2
  exit 1
fi
yq eval -e "$test_hook"' |
  (.metadata.labels."app.kubernetes.io/name" == null) and
  ((.spec.volumes[0].projected.sources[0].secret.items | @json) == "[{\"key\":\"ca.crt\",\"path\":\"ca.crt\"}]") and
  (.spec.volumes[0].projected.sources[1].secret.name == "tenant-rustfs-client-tls")' - <<<"$nondefault_generated" >/dev/null

native_tls_connection=$(render_chart --set tls.enabled=true --set tls.existingSecret=server-tls --set tls.trustSecret=private-ca)
native_tls_hook_command=$(yq eval "$test_hook | .spec.containers[0].command | @json" - <<<"$native_tls_connection")
if [[ "$native_tls_hook_command" != "$tls_probe_prefix$tls_hook_retry"',"--cacert","/opt/tls/ca.crt","https://rustfs-svc.rustfs.svc.cluster.local:9000/health"]' ]]; then
  echo "Native TLS Helm test must use the configured private CA: $native_tls_hook_command" >&2
  exit 1
fi
yq eval -e "$test_hook"' |
  ((.spec.volumes[0].projected.sources | length) == 1) and
  (.spec.volumes[0].projected.sources[0].secret.name == "private-ca")' - <<<"$native_tls_connection" >/dev/null

public_tls_connection=$(render_chart --set tls.enabled=true --set tls.existingSecret=server-tls)
public_tls_hook_command=$(yq eval "$test_hook | .spec.containers[0].command | @json" - <<<"$public_tls_connection")
if [[ "$public_tls_hook_command" != "$tls_probe_prefix$tls_hook_retry"',"https://rustfs-svc.rustfs.svc.cluster.local:9000/health"]' ]]; then
  echo "Native TLS Helm test must support system trust roots: $public_tls_hook_command" >&2
  exit 1
fi
yq eval -e "$test_hook | .spec.volumes == null" - <<<"$public_tls_connection" >/dev/null

http_connection=$(render_chart)
yq eval -e "$test_hook"' |
  ((.spec.containers[0].command | @json) == "[\"wget\"]") and
  (.spec.containers[0].args[-1] == "rustfs-svc:9000/health")' - <<<"$http_connection" >/dev/null

if ! grep -Fq 'RUSTFS_VOLUMES: "https://tenant-rustfs-{0...3}.tenant-rustfs-headless.object-storage.svc.cluster.corp:9443/data/rustfs{0...3}"' <<<"$nondefault_generated"; then
  echo "Combined generated topology must use its release fullname, namespace, domain, mTLS scheme, and endpoint port" >&2
  exit 1
fi
if grep -Eq 'nslookup|nc -z|wait_for_peer' <<<"$nondefault_generated"; then
  echo "Combined generated topology must not render peer DNS or TCP gates" >&2
  exit 1
fi

default_scheme_port_generated=$(render_distributed_configmap \
  --set service.endpoint.port=80 \
  --set config.rustfs.address=:80)
if ! grep -Fq 'rustfs-headless.rustfs.svc.cluster.local:80/' <<<"$default_scheme_port_generated"; then
  echo "Chart-generated topology must retain an explicit HTTP default port" >&2
  exit 1
fi

# Unrelated extraEnv entries follow the generated entries so dependent
# environment expansion keeps working.
generated_with_extra_env=$(render_distributed_statefulset \
  --set 'extraEnv[0].name=CUSTOM_ENV' \
  --set 'extraEnv[0].value=custom-value')
generated_with_extra_names=$(statefulset_env_names <<<"$generated_with_extra_env")
if [[ "$generated_with_extra_names" != "RUSTFS_CHART_POD_NAME RUSTFS_LOCAL_ENDPOINT_HOST CUSTOM_ENV" ]]; then
  echo "extraEnv must be appended after generated topology env entries" >&2
  exit 1
fi

# Explicit bounded/fail-fast modes retain their legacy DNS locality semantics,
# so the generated anchor must not make the runtime reject the configuration.
for legacy_wait_mode in bounded '  Strict  '; do
  bounded_wait_mode=$(render_distributed_statefulset \
    --set 'extraEnv[0].name=RUSTFS_STARTUP_TOPOLOGY_WAIT_MODE' \
    --set-string "extraEnv[0].value=$legacy_wait_mode")
  bounded_wait_env_names=$(statefulset_env_names <<<"$bounded_wait_mode")
  bounded_wait_value=$(yq eval '.spec.template.spec.containers[0].env[0].value' - <<<"$bounded_wait_mode")
  if [[ "$bounded_wait_env_names" != "RUSTFS_STARTUP_TOPOLOGY_WAIT_MODE" || "$bounded_wait_value" != "$legacy_wait_mode" ]]; then
    echo "Startup mode $legacy_wait_mode must opt out of the generated local endpoint anchor" >&2
    exit 1
  fi
done

unknown_wait_mode=$(render_distributed_statefulset \
  --set 'extraEnv[0].name=RUSTFS_STARTUP_TOPOLOGY_WAIT_MODE' \
  --set 'extraEnv[0].value=invalid-mode')
unknown_wait_env_names=$(statefulset_env_names <<<"$unknown_wait_mode")
if [[ "$unknown_wait_env_names" != "RUSTFS_STARTUP_TOPOLOGY_WAIT_MODE" ]]; then
  echo "An unknown explicit startup mode must not receive a generated local endpoint anchor" >&2
  exit 1
fi

dynamic_wait_mode=$(render_distributed_statefulset \
  --set 'extraEnv[0].name=RUSTFS_STARTUP_TOPOLOGY_WAIT_MODE' \
  --set 'extraEnv[0].valueFrom.configMapKeyRef.name=startup-policy' \
  --set 'extraEnv[0].valueFrom.configMapKeyRef.key=mode')
dynamic_wait_env_names=$(statefulset_env_names <<<"$dynamic_wait_mode")
if [[ "$dynamic_wait_env_names" != "RUSTFS_STARTUP_TOPOLOGY_WAIT_MODE" ]]; then
  echo "Dynamically sourced startup mode must opt out of the generated local endpoint anchor" >&2
  exit 1
fi

orchestrated_wait_mode=$(render_distributed_statefulset \
  --set 'extraEnv[0].name=RUSTFS_STARTUP_TOPOLOGY_WAIT_MODE' \
  --set 'extraEnv[0].value=orchestrated')
orchestrated_wait_env_names=$(statefulset_env_names <<<"$orchestrated_wait_mode")
if [[ "$orchestrated_wait_env_names" != "RUSTFS_CHART_POD_NAME RUSTFS_LOCAL_ENDPOINT_HOST RUSTFS_STARTUP_TOPOLOGY_WAIT_MODE" ]]; then
  echo "Explicit orchestrated startup mode must retain one generated local endpoint anchor" >&2
  exit 1
fi

# Existing POD_NAME remains independent from the chart-private Downward API
# variable, while an explicit anchor disables automatic anchor injection.
existing_pod_name=$(render_distributed_statefulset \
  --set 'extraEnv[0].name=POD_NAME' \
  --set 'extraEnv[0].valueFrom.fieldRef.fieldPath=metadata.name')
existing_pod_name_names=$(statefulset_env_names <<<"$existing_pod_name")
existing_pod_name_count=$(yq eval '[.spec.template.spec.containers[0].env[] | select(.name == "POD_NAME")] | length' - <<<"$existing_pod_name")
existing_pod_name_field=$(yq eval '.spec.template.spec.containers[0].env[] | select(.name == "POD_NAME") | .valueFrom.fieldRef.fieldPath' - <<<"$existing_pod_name")
existing_chart_pod_name_field=$(yq eval '.spec.template.spec.containers[0].env[] | select(.name == "RUSTFS_CHART_POD_NAME") | .valueFrom.fieldRef.fieldPath' - <<<"$existing_pod_name")
existing_pod_name_anchor=$(statefulset_env_value RUSTFS_LOCAL_ENDPOINT_HOST <<<"$existing_pod_name")
if [[ "$existing_pod_name_names" != "RUSTFS_CHART_POD_NAME RUSTFS_LOCAL_ENDPOINT_HOST POD_NAME" ||
      "$existing_pod_name_count" != "1" ||
      "$existing_pod_name_field" != "metadata.name" ||
      "$existing_chart_pod_name_field" != "metadata.name" ||
      "$existing_pod_name_anchor" != '$(RUSTFS_CHART_POD_NAME).rustfs-headless.rustfs.svc.cluster.local' ]]; then
  echo "An existing extraEnv POD_NAME must be preserved without interfering with the automatic anchor" >&2
  exit 1
fi

existing_local_anchor=$(render_distributed_statefulset \
  --set 'extraEnv[0].name=RUSTFS_LOCAL_ENDPOINT_HOST' \
  --set-string 'extraEnv[0].value=rustfs-0.rustfs-headless.rustfs.svc.cluster.local')
existing_local_anchor_names=$(statefulset_env_names <<<"$existing_local_anchor")
existing_local_anchor_value=$(statefulset_env_value RUSTFS_LOCAL_ENDPOINT_HOST <<<"$existing_local_anchor")
if [[ "$existing_local_anchor_names" != "RUSTFS_LOCAL_ENDPOINT_HOST" || "$existing_local_anchor_value" != "rustfs-0.rustfs-headless.rustfs.svc.cluster.local" ]]; then
  echo "An existing explicit local endpoint anchor must be preserved without a generated duplicate" >&2
  exit 1
fi

# `helm upgrade --reuse-values` can omit keys introduced by the new chart.
# A missing localEndpointHost map keeps the new safe default instead of
# failing template evaluation.
missing_local_endpoint_host_values=$(render_distributed_statefulset \
  --set-json 'localEndpointHost=null')
missing_local_endpoint_host_names=$(statefulset_env_names <<<"$missing_local_endpoint_host_values")
if [[ "$missing_local_endpoint_host_names" != "RUSTFS_CHART_POD_NAME RUSTFS_LOCAL_ENDPOINT_HOST" ]]; then
  echo "Missing localEndpointHost values from a reused release must default to automatic anchor injection" >&2
  exit 1
fi

# An opaque existing Secret keeps the historical DNS path by default because
# it may hide runtime topology or startup-mode overrides. A credentials-only
# Secret can explicitly opt in without changing envFrom precedence.
existing_secret_statefulset=$(render_distributed_statefulset \
  --set secret.existingSecret=legacy-rustfs-config)
existing_secret_env_names=$(statefulset_env_names <<<"$existing_secret_statefulset")
existing_secret_env_from=$(yq eval '[.spec.template.spec.containers[0].envFrom[] | (.configMapRef.name // .secretRef.name)] | join(" ")' - <<<"$existing_secret_statefulset")
if [[ -n "$existing_secret_env_names" || "$existing_secret_env_from" != "rustfs-config legacy-rustfs-config" ]]; then
  echo "An opaque existingSecret must default to the legacy environment path" >&2
  exit 1
fi

existing_secret_opt_in=$(render_distributed_statefulset \
  --set secret.existingSecret=legacy-rustfs-config \
  --set localEndpointHost.autoInject=true)
existing_secret_opt_in_names=$(statefulset_env_names <<<"$existing_secret_opt_in")
existing_secret_opt_in_env_from=$(yq eval '[.spec.template.spec.containers[0].envFrom[] | (.configMapRef.name // .secretRef.name)] | join(" ")' - <<<"$existing_secret_opt_in")
if [[ "$existing_secret_opt_in_names" != "RUSTFS_CHART_POD_NAME RUSTFS_LOCAL_ENDPOINT_HOST" ||
      "$existing_secret_opt_in_env_from" != "rustfs-config legacy-rustfs-config" ]]; then
  echo "A credentials-only existingSecret must support explicit automatic anchor injection" >&2
  exit 1
fi

# A Secret that hides a custom topology can explicitly preserve the historical
# DNS path. No explicit env entries are added, and envFrom ordering is unchanged.
existing_secret_opt_out=$(render_distributed_statefulset \
  --set secret.existingSecret=legacy-rustfs-config \
  --set localEndpointHost.autoInject=false)
existing_secret_opt_out_env_names=$(statefulset_env_names <<<"$existing_secret_opt_out")
existing_secret_opt_out_env_from=$(yq eval '[.spec.template.spec.containers[0].envFrom[] | (.configMapRef.name // .secretRef.name)] | join(" ")' - <<<"$existing_secret_opt_out")
if [[ -n "$existing_secret_opt_out_env_names" || "$existing_secret_opt_out_env_from" != "rustfs-config legacy-rustfs-config" ]]; then
  echo "localEndpointHost.autoInject=false must preserve the legacy existingSecret environment path" >&2
  exit 1
fi

quoted_local_endpoint_host_status=0
quoted_local_endpoint_host_error=$(render_distributed_statefulset \
  --set secret.existingSecret=legacy-rustfs-config \
  --set-string localEndpointHost.autoInject=false 2>&1) || quoted_local_endpoint_host_status=$?
if [[ $quoted_local_endpoint_host_status -eq 0 ||
      "$quoted_local_endpoint_host_error" != *"localEndpointHost.autoInject must be a boolean or null"* ]]; then
  echo "A quoted localEndpointHost.autoInject value must fail closed instead of becoming truthy" >&2
  exit 1
fi

missing_local_endpoint_host_with_secret=$(render_distributed_statefulset \
  --set secret.existingSecret=legacy-rustfs-config \
  --set-json 'localEndpointHost=null')
if [[ -n "$(statefulset_env_names <<<"$missing_local_endpoint_host_with_secret")" ]]; then
  echo "A reused release without localEndpointHost values must not override an opaque existingSecret" >&2
  exit 1
fi

# An explicit topology disables inference, but an address override alone keeps
# the generated anchor so RustFS can validate the effective port before format
# initialization.
volumes_override_statefulset=$(render_distributed_statefulset \
  --set 'extraEnv[0].name=RUSTFS_VOLUMES' \
  --set-string 'extraEnv[0].value=http://legacy.example/data')
volumes_override_names=$(statefulset_env_names <<<"$volumes_override_statefulset")
volumes_override_value=$(yq eval '.spec.template.spec.containers[0].env[0].value' - <<<"$volumes_override_statefulset")
if [[ "$volumes_override_names" != "RUSTFS_VOLUMES" || "$volumes_override_value" != "http://legacy.example/data" ]]; then
  echo "extraEnv RUSTFS_VOLUMES must retain precedence without a generated anchor" >&2
  exit 1
fi

address_override_statefulset=$(render_distributed_statefulset \
  --set service.endpoint.port=9443 \
  --set 'extraEnv[0].name=RUSTFS_ADDRESS' \
  --set-string 'extraEnv[0].value=:9443')
address_override_names=$(statefulset_env_names <<<"$address_override_statefulset")
address_override_value=$(statefulset_env_value RUSTFS_ADDRESS <<<"$address_override_statefulset")
address_override_anchor_count=$(yq eval '[.spec.template.spec.containers[0].env[] | select(.name == "RUSTFS_LOCAL_ENDPOINT_HOST")] | length' - <<<"$address_override_statefulset")
if [[ "$address_override_names" != "RUSTFS_CHART_POD_NAME RUSTFS_LOCAL_ENDPOINT_HOST RUSTFS_ADDRESS" ||
      "$address_override_value" != ":9443" ||
      "$address_override_anchor_count" != "1" ]]; then
  echo "extraEnv RUSTFS_ADDRESS must retain one generated local endpoint anchor" >&2
  exit 1
fi

# Explicit volumes remain authoritative: the chart must not infer any identity,
# while a user-supplied local endpoint anchor remains allowed.
custom_volumes_statefulset=$(render_distributed_statefulset \
  --set config.rustfs.volumes=http://example.test/data)
custom_volumes_env_names=$(statefulset_env_names <<<"$custom_volumes_statefulset")
if [[ -n "$custom_volumes_env_names" ]]; then
  echo "Custom volumes must not receive generated topology env entries" >&2
  exit 1
fi

custom_volumes_with_anchor=$(render_distributed_statefulset \
  --set config.rustfs.volumes=http://example.test/data \
  --set 'extraEnv[0].name=RUSTFS_LOCAL_ENDPOINT_HOST' \
  --set 'extraEnv[0].value=example.test')
custom_anchor=$(statefulset_env_value RUSTFS_LOCAL_ENDPOINT_HOST <<<"$custom_volumes_with_anchor")
if [[ "$custom_anchor" != "example.test" ]]; then
  echo "Custom volumes must allow a user-supplied local endpoint anchor" >&2
  exit 1
fi

if grep -q 'RUSTFS_LOCAL_ENDPOINT_HOST' <<<"$standalone_default_output"; then
  echo "Standalone mode must not receive a distributed local endpoint anchor" >&2
  exit 1
fi

# Every generated server pool uses its runtime pod name with the shared root
# headless service. No pool waits for another pool's DNS or TCP listener.
multi_pool_startup=$(helm template rustfs "$CHART_DIR" \
  --namespace rustfs \
  --set secret.rustfs.access_key=test-access-key \
  --set secret.rustfs.secret_key=test-secret-key \
  --set pools.enabled=true \
  --set 'pools.list[0].replicaCount=2' \
  --set 'pools.list[1].replicaCount=2')
multi_pool_anchor_count=$(grep -c 'name: RUSTFS_LOCAL_ENDPOINT_HOST' <<<"$multi_pool_startup" || true)
if [[ $multi_pool_anchor_count -ne 2 ]]; then
  echo "Every generated server pool must receive RUSTFS_LOCAL_ENDPOINT_HOST" >&2
  exit 1
fi
if grep -Eq 'nslookup|nc -z|wait_for_peer' <<<"$multi_pool_startup"; then
  echo "Multi-pool init must not wait for peer DNS or TCP" >&2
  exit 1
fi
if grep -q 'rustfs-pool1-headless' <<<"$multi_pool_startup"; then
  echo "Multi-pool local endpoint identity must use the shared root headless service" >&2
  exit 1
fi

# volumeClaimTemplates must not contain empty annotations when pvcAnnotations are unset,
# because Kubernetes treats annotations: {} as a mutation of the immutable field.
no_ann_output=$(render_distributed_statefulset)
if grep -A1 'kind: PersistentVolumeClaim' <<<"$no_ann_output" | grep -q 'annotations:'; then
  echo "Empty pvcAnnotations must not render an annotations key in volumeClaimTemplates" >&2
  exit 1
fi

# Distributed mode with replicaCount < 2 must fail rendering.
low_replica_status=0
render_distributed_statefulset --set replicaCount=1 >/dev/null 2>&1 || low_replica_status=$?
if [[ $low_replica_status -eq 0 ]]; then
  echo "Distributed mode with replicaCount=1 must fail rendering" >&2
  exit 1
fi

# service.externalIPs must render correctly when supplied.
external_ips_output=$(helm template rustfs "$CHART_DIR" \
  --namespace rustfs \
  --set secret.rustfs.access_key=test-access-key \
  --set secret.rustfs.secret_key=test-secret-key \
  --set 'service.externalIPs[0]=203.0.113.1')
if ! grep -A2 'externalIPs:' <<<"$external_ips_output" | grep -q '203.0.113.1'; then
  echo "service.externalIPs must contain 203.0.113.1" >&2
  exit 1
fi

# extraContainers + service.extraPorts + ingress servicePort put a sidecar (e.g. an
# oauth2-proxy gatekeeper) in front of the console.
sidecar_args=(
  --set service.console.port=9755
  --set 'extraContainers[0].name=gatekeeper'
  --set 'extraContainers[0].image=quay.io/oauth2-proxy/oauth2-proxy:v7.15.6'
  --set-string 'extraContainers[0].args[0]=--upstream=http://127.0.0.1:9755/'
  --set 'extraContainers[0].ports[0].name=oauth2-proxy'
  --set 'extraContainers[0].ports[0].containerPort=4180'
  --set 'service.extraPorts[0].name=gatekeeper'
  --set 'service.extraPorts[0].port=4180'
  --set 'service.extraPorts[0].targetPort=oauth2-proxy'
  --set 'ingress.hosts[0].host=console.example.test'
  --set 'ingress.hosts[0].paths[0].path=/'
  --set 'ingress.hosts[0].paths[0].pathType=Prefix'
  --set 'ingress.hosts[0].paths[0].servicePort=gatekeeper'
)

assert_sidecar_container() {
  local output="$1" label="$2" names
  names=$(yq eval '[.spec.template.spec.containers[].name] | join(" ")' - <<<"$output")
  if [[ "$names" != "rustfs gatekeeper" ]]; then
    echo "extraContainers must follow the rustfs container in $label, got '$names'" >&2
    exit 1
  fi
  yq eval -e '.spec.template.spec.containers[1].args[0] == "--upstream=http://127.0.0.1:9755/"' - <<<"$output" >/dev/null
}

assert_sidecar_container "$(render_standalone_deployment "${sidecar_args[@]}")" "standalone Deployment"
assert_sidecar_container "$(render_distributed_statefulset "${sidecar_args[@]}")" "distributed StatefulSet"

sidecar_output=$(render_chart "${sidecar_args[@]}")
sidecar_service_ports=$(yq eval 'select(.kind == "Service" and .metadata.name == "rustfs-svc") | [.spec.ports[] | .name + ":" + (.targetPort | tostring)] | join(" ")' - <<<"$sidecar_output" | sed '/^$/d')
if [[ "$sidecar_service_ports" != "endpoint:endpoint gatekeeper:oauth2-proxy" ]]; then
  echo "service.extraPorts must be appended to rustfs-svc, got '$sidecar_service_ports'" >&2
  exit 1
fi
yq eval -e 'select(.kind == "Ingress") | .spec.rules[0].http.paths[0].backend.service |
  (.name == "rustfs-svc" and .port.name == "gatekeeper")' - <<<"$sidecar_output" >/dev/null
sidecar_contour=$(render_chart "${sidecar_args[@]}" --set ingress.className=contour)
yq eval -e 'select(.kind == "HTTPProxy") | .spec.routes[0].services[0] |
  (.name == "rustfs-svc" and .port == 4180)' - <<<"$sidecar_contour" >/dev/null
if error=$(render_chart "${sidecar_args[@]}" --set 'service.extraPorts[0].name=endpoint' 2>&1) ||
  [[ "$error" != *"unique port names"* ]]; then
  echo "Sidecar ports must not shadow the S3 port" >&2
  exit 1
fi

default_output=$(render_chart)
default_containers=$(yq eval 'select(.kind == "Deployment") | [.spec.template.spec.containers[].name] | join(" ")' - <<<"$default_output" | sed '/^$/d')
default_service_ports=$(yq eval 'select(.kind == "Service" and .metadata.name == "rustfs-svc") | [.spec.ports[].name] | join(" ")' - <<<"$default_output" | sed '/^$/d')
if [[ "$default_containers" != "rustfs" || "$default_service_ports" != "endpoint" ]]; then
  echo "Without extraContainers/extraPorts the pod must keep only rustfs and rustfs-svc only endpoint" >&2
  exit 1
fi

# Published data Service options must not carry over to management.
split_services=$(render_chart --set service.type=NodePort --set 'service.externalIPs[0]=203.0.113.1' \
  --set 'service.annotations.example\.com/data-only=true' --set service.endpoint.port=9105 \
  --set service.console.port=9755 --set config.rustfs.console_enable=false)
yq eval -e 'select(.kind == "Service" and .metadata.name == "rustfs-svc") |
  .spec.type == "NodePort" and .spec.externalIPs[0] == "203.0.113.1" and
  .spec.publishNotReadyAddresses != true and
  (.spec.ports | length) == 1 and .spec.ports[0].nodePort == 32000' - <<<"$split_services" >/dev/null
yq eval -e 'select(.kind == "Service" and .metadata.name == "rustfs-management") |
  .spec.type == "ClusterIP" and .spec.externalIPs == null and
  .spec.publishNotReadyAddresses != true and
  .metadata.annotations == null and (.spec.ports | length) == 1 and
  .spec.ports[0].nodePort == null and .spec.ports[0].port == 9755' - <<<"$split_services" >/dev/null
yq eval -e 'select(.kind == "ConfigMap") |
  .data.RUSTFS_ADDRESS == ":9105" and .data.RUSTFS_CONSOLE_ADDRESS == ":9755" and
  .data.RUSTFS_CONSOLE_ENABLE == "false" and .data.RUSTFS_ADMIN_LEGACY_ON_S3 == "false"' - <<<"$split_services" >/dev/null
yq eval -e 'select(.kind == "Ingress") |
  (.spec.rules | length) == 1 and .spec.rules[0].http.paths[0].backend.service.name == "rustfs-svc"' - <<<"$split_services" >/dev/null
if render_chart --set service.console.port=9755 --set config.rustfs.console_address=:9001 > /dev/null 2>&1; then
  echo "A management bind port conflicting with the Service must fail rendering" >&2
  exit 1
fi
if bad_data_address=$(render_chart --set service.endpoint.port=9105 \
  --set 'extraEnv[0].name=RUSTFS_ADDRESS' --set-string 'extraEnv[0].value=:9000' 2>&1) ||
  [[ "$bad_data_address" != *"extraEnv RUSTFS_ADDRESS must use port 9105"* ]]; then
  echo "An extraEnv data address must match the data Service port" >&2
  exit 1
fi
if unknown_management_address=$(render_distributed_statefulset --set service.console.port=9755 \
  --set 'extraEnv[0].name=RUSTFS_CONSOLE_ADDRESS' \
  --set 'extraEnv[0].valueFrom.secretKeyRef.name=opaque' \
  --set 'extraEnv[0].valueFrom.secretKeyRef.key=address' 2>&1) ||
  [[ "$unknown_management_address" != *"extraEnv RUSTFS_CONSOLE_ADDRESS must use a literal address"* ]]; then
  echo "An extraEnv management address must declare its port at render time" >&2
  exit 1
fi
if render_chart --set 'service.extraPorts[0].name=unexpected' --set 'service.extraPorts[0].port=9001' > /dev/null 2>&1; then
  echo "A data extra port targeting the management listener must fail rendering" >&2
  exit 1
fi

legacy_service=$(render_chart --set service.type=NodePort --set service.console.legacySharedService=true)
yq eval -e 'select(.kind == "Service" and .metadata.name == "rustfs-svc") |
  .spec.ports[1].name == "console" and .spec.ports[1].nodePort == 32001' - <<<"$legacy_service" >/dev/null
local_gateway=$(render_chart --set gatewayApi.enabled=true --set gatewayApi.listeners.tls.enabled=true \
  --set gatewayApi.endpointHostname=s3.example.test --set-string service.console.publishViaProxy=false)
if grep -Eq 'kind: TLSRoute|name: rustfs-route$' <<<"$local_gateway"; then
  echo "The management Gateway routes must be opt-in even with a TLS listener" >&2
  exit 1
fi
yq eval -e 'select(.kind == "HTTPRoute" and .metadata.name == "rustfs-redirect") |
  (.spec.hostnames | length) == 1 and .spec.hostnames[0] == "s3.example.test"' - <<<"$local_gateway" >/dev/null

trusted_ingress=$(render_chart --set service.console.publishViaProxy=true --set ingress.className=nginx)
yq eval -e 'select(.kind == "Ingress") |
  .spec.rules[0].http.paths[0].backend.service.name == "rustfs-management"' - <<<"$trusted_ingress" >/dev/null
yq eval-all -e '[select(.kind == "HTTPProxy")] | length == 0' - <<<"$trusted_ingress" >/dev/null

for controller in nginx contour; do
  legacy_host=(--set "ingress.className=$controller" --set 'ingress.hosts[0].host=unknown.example.test' \
    --set 'ingress.hosts[0].paths[0].path=/')
  private_host=$(render_chart "${legacy_host[@]}")
  yq eval-all -e '[select(.kind == "Ingress" or .kind == "HTTPProxy")] | length == 0' - <<<"$private_host" >/dev/null
  if error=$(render_chart "${legacy_host[@]}" --set service.console.publishViaProxy=true 2>&1) ||
    [[ "$error" != *"servicePort explicitly"* ]]; then
    echo "$controller must not publish an implicit management route" >&2
    exit 1
  fi
  if error=$(render_chart "${legacy_host[@]}" --set 'ingress.hosts[0].paths[0].servicePort=typo' 2>&1) ||
    [[ "$error" != *"unknown service port typo"* ]]; then
    echo "$controller must reject undeclared Service ports" >&2
    exit 1
  fi
  if error=$(render_chart "${legacy_host[@]}" --set service.console.publishViaProxy=true \
    --set 'ingress.hosts[0].host=' --set 'ingress.hosts[0].paths[0].servicePort=console' 2>&1) ||
    [[ "$error" != *"require a host"* ]]; then
    echo "$controller must not render a catch-all management route" >&2
    exit 1
  fi
done

trusted_contour=$(render_chart --set service.console.publishViaProxy=true --set ingress.className=contour \
  --set service.console.port=19001 --set service.endpoint.port=19000 \
  --set ingress.tls.enabled=true --set ingress.tls.existingSecret.enabled=true \
  --set ingress.tls.existingSecret.name=rustfs-ingress-cert)
yq eval-all -e '[select(.kind == "Ingress")] | length == 0' - <<<"$trusted_contour" >/dev/null
yq eval-all -e '[select(.kind == "HTTPProxy")] | length == 2' - <<<"$trusted_contour" >/dev/null
yq eval-all -e '[select(.kind == "HTTPProxy") | .metadata.name] | unique | length == 2' - <<<"$trusted_contour" >/dev/null
yq eval-all -e '[.. | select(tag == "!!map") | keys | select(length != (unique | length))] |
  length == 0' - <<<"$trusted_contour" >/dev/null
yq eval -e 'select(.kind == "HTTPProxy" and .spec.virtualhost.fqdn == "console.rustfs.com") |
  .spec.routes[0].services[0].name == "rustfs-management" and .spec.routes[0].services[0].port == 19001 and
  .spec.virtualhost.tls.secretName == "rustfs-ingress-cert"' - <<<"$trusted_contour" >/dev/null
yq eval -e 'select(.kind == "HTTPProxy" and .spec.virtualhost.fqdn == "endpoint.rustfs.com") |
  .spec.routes[0].services[0].name == "rustfs-svc" and .spec.routes[0].services[0].port == 19000 and
  .spec.virtualhost.tls.secretName == "rustfs-ingress-cert"' - <<<"$trusted_contour" >/dev/null

private_contour=$(render_chart --set ingress.className=contour)
yq eval-all -e '[select(.kind == "HTTPProxy")] | length == 1' - <<<"$private_contour" >/dev/null
yq eval -e 'select(.kind == "HTTPProxy" and .spec.virtualhost.fqdn == "endpoint.rustfs.com") |
  .spec.routes[0].services[0].name == "rustfs-svc"' - <<<"$private_contour" >/dev/null
disabled_contour=$(render_chart --set ingress.className=contour --set ingress.enabled=false)
yq eval-all -e '[select(.kind == "Ingress" or .kind == "HTTPProxy")] | length == 0' - <<<"$disabled_contour" >/dev/null
if duplicate_contour=$(render_chart --set ingress.className=contour --set service.console.publishViaProxy=true \
  --set-json 'ingress.hosts=[{"host":"shared.example.test","paths":[{"path":"/s3","servicePort":"endpoint"}]},{"host":"shared.example.test","paths":[{"path":"/console","servicePort":"console"}]}]' 2>&1) ||
  [[ "$duplicate_contour" != *"Contour host shared.example.test must only be declared once"* ]]; then
  echo "Contour must reject duplicate host declarations" >&2
  exit 1
fi

tls_args=(--set ingress.enabled=false --set gatewayApi.enabled=true --set gatewayApi.gatewayClass=istio \
  --set gatewayApi.listeners.tls.enabled=true --set service.console.port=9755 --set service.endpoint.port=9105 \
  --set gatewayApi.hostname=admin.example.test)
trusted_gateway=$(render_chart "${tls_args[@]}" --set service.console.publishViaProxy=true)
yq eval -e 'select(.kind == "TLSRoute") |
  (.spec.hostnames | length) == 1 and .spec.hostnames[0] == "admin.example.test" and
  .spec.rules[0].backendRefs[0].name == "rustfs-management" and
  .spec.rules[0].backendRefs[0].port == 9755' - <<<"$trusted_gateway" >/dev/null

s3_gateway=$(render_chart "${tls_args[@]}" --set gatewayApi.endpointHostname=s3.example.test \
  --set gatewayApi.listeners.tls.backendPort=9105)
yq eval -e 'select(.kind == "TLSRoute") |
  (.spec.hostnames | length) == 1 and .spec.hostnames[0] == "s3.example.test" and
  .spec.rules[0].backendRefs[0].name == "rustfs-svc" and
  .spec.rules[0].backendRefs[0].port == 9105' - <<<"$s3_gateway" >/dev/null
yq eval-all -e '[select(.kind == "DestinationRule" or .kind == "ServersTransport" or .kind == "HTTPProxy" or .kind == "Ingress")] |
  length == 0' - <<<"$s3_gateway" >/dev/null
yq eval-all -e '[select(.kind == "HTTPRoute" or .kind == "TLSRoute") |
  .spec.hostnames[] | select(. != "s3.example.test")] | length == 0' - <<<"$s3_gateway" >/dev/null
yq eval-all -e '[select(.kind == "HTTPRoute" or .kind == "TLSRoute") |
  .spec.rules[].backendRefs[]? | select(.name != "rustfs-svc" or .port != 9105)] | length == 0' - <<<"$s3_gateway" >/dev/null
sidecar_gateway=$(render_chart "${tls_args[@]}" "${sidecar_args[@]}" --set gatewayApi.listeners.tls.backendPort=4180)
yq eval -e 'select(.kind == "TLSRoute") | .spec.hostnames[0] == "admin.example.test" and
  .spec.rules[0].backendRefs[0].name == "rustfs-svc" and .spec.rules[0].backendRefs[0].port == 4180' - <<<"$sidecar_gateway" >/dev/null
if error=$(render_chart "${tls_args[@]}" --set service.console.publishViaProxy=true --set gatewayApi.hostname= 2>&1) ||
  [[ "$error" != *"require"*"gatewayApi.hostname"* ]]; then
  echo "Management routes must have a hostname" >&2
  exit 1
fi
if error=$(render_chart "${tls_args[@]}" --set gatewayApi.listeners.tls.backendPort=9105 2>&1) ||
  [[ "$error" != *"requires gatewayApi.endpointHostname"* ]]; then
  echo "S3 TLS passthrough must not fall back to the management hostname" >&2
  exit 1
fi
for port in 0 3333 invalid; do
  if error=$(render_chart "${tls_args[@]}" --set service.console.publishViaProxy=true \
    --set "gatewayApi.listeners.tls.backendPort=$port" 2>&1) || [[ "$error" != *"must match a declared Service port"* ]]; then
    echo "TLSRoute must reject undeclared backend port $port" >&2
    exit 1
  fi
done

distributed_management=$(helm template rustfs "$CHART_DIR" --set secret.allowInsecureDefaults=true)
for service in rustfs-svc rustfs-management; do
  SERVICE_NAME="$service" yq eval -e 'select(.kind == "Service" and .metadata.name == strenv(SERVICE_NAME)) |
    .spec.publishNotReadyAddresses != true' - <<<"$distributed_management" >/dev/null
done
yq eval -e 'select(.kind == "Service" and .metadata.name == "rustfs-headless") |
  .spec.clusterIP == "None" and .spec.publishNotReadyAddresses and
  (.spec.ports | length) == 1 and .spec.ports[0].name == "endpoint"' - <<<"$distributed_management" >/dev/null

# Pod Security Standards restricted requires RuntimeDefault seccomp on the pod.
for renderer in render_standalone_deployment render_distributed_statefulset; do
  security_context_output=$("$renderer")
  if [[ "$(yq eval '.spec.template.spec.securityContext.seccompProfile.type' - <<<"$security_context_output")" != "RuntimeDefault" ]]; then
    echo "$renderer must set podSecurityContext.seccompProfile.type=RuntimeDefault" >&2
    exit 1
  fi
done

if [[ -n "$(render_chart | yq eval 'select(.kind == "NetworkPolicy") | .metadata.name' - | sed '/^$/d')" ]]; then
  echo "NetworkPolicy must not render unless networkPolicy.enabled=true" >&2
  exit 1
fi

render_distributed_network_policy() {
  helm template rustfs "$CHART_DIR" \
    --namespace rustfs \
    --set secret.rustfs.access_key=test-access-key \
    --set secret.rustfs.secret_key=test-secret-key \
    --set networkPolicy.enabled=true \
    --show-only templates/networkpolicy.yaml \
    "$@"
}

netpol_open=$(render_distributed_network_policy)
netpol_open_ingress=$(yq eval '[.spec.ingress[] | ([.ports[].port] | join(",")) + ":" + ((.from // []) | length | tostring)] | join(" ")' - <<<"$netpol_open")
netpol_open_egress=$(yq eval -o=json -I=0 '.spec.egress' - <<<"$netpol_open")
if [[ "$netpol_open_ingress" != "9000:1 9000,9001:0" || "$netpol_open_egress" != '[{}]' ]]; then
  echo "Default NetworkPolicy must allow peers and any client on endpoint/console and all egress, got '$netpol_open_ingress' '$netpol_open_egress'" >&2
  exit 1
fi

netpol_restricted=$(render_distributed_network_policy \
  --set networkPolicy.allowExternal=false \
  --set networkPolicy.allowExternalEgress=false \
  --set 'networkPolicy.ingressFrom[0].namespaceSelector.matchLabels.name=gateway' \
  --set 'networkPolicy.extraIngress[0].ports[0].port=9000' \
  --set 'networkPolicy.extraEgress[0].ports[0].port=443' \
  --set 'service.extraPorts[0].name=oauth2-proxy' \
  --set 'service.extraPorts[0].port=4180' \
  --set 'service.extraPorts[0].targetPort=oauth2-proxy')
netpol_selector=$(yq eval '.spec.podSelector.matchLabels | to_entries | map(.key + "=" + .value) | join(",")' - <<<"$netpol_restricted")
netpol_client_ports=$(yq eval '[.spec.ingress[1].ports[].port] | join(",")' - <<<"$netpol_restricted")
netpol_client_from=$(yq eval '.spec.ingress[1].from[0].namespaceSelector.matchLabels.name' - <<<"$netpol_restricted")
netpol_egress=$(yq eval '[.spec.egress[] | ([.ports[].port] | join(","))] | join(" ")' - <<<"$netpol_restricted")
netpol_peer_to=$(yq eval '.spec.egress[1].to[0].podSelector.matchLabels["app.kubernetes.io/name"]' - <<<"$netpol_restricted")
if [[ "$netpol_selector" != "app.kubernetes.io/name=rustfs,app.kubernetes.io/instance=rustfs" ]]; then
  echo "NetworkPolicy must select the rustfs pods, got '$netpol_selector'" >&2
  exit 1
fi
if [[ "$netpol_client_ports" != "9000,9001,oauth2-proxy" || "$netpol_client_from" != "gateway" ]]; then
  echo "allowExternal=false must limit endpoint, console and extra ports to ingressFrom, got '$netpol_client_ports' from '$netpol_client_from'" >&2
  exit 1
fi
if [[ "$(yq eval '.spec.ingress | length' - <<<"$netpol_restricted")" != "3" ]]; then
  echo "networkPolicy.extraIngress must be appended to the ingress rules" >&2
  exit 1
fi
if [[ "$netpol_egress" != "53,53,5353,5353 9000 443" || "$netpol_peer_to" != "rustfs" ]]; then
  echo "allowExternalEgress=false must allow only DNS, rustfs peers and extraEgress, got '$netpol_egress'" >&2
  exit 1
fi

netpol_peers_only=$(render_chart \
  --set networkPolicy.enabled=true \
  --set networkPolicy.allowExternal=false \
  --show-only templates/networkpolicy.yaml)
if [[ "$(yq eval '[.spec.ingress[] | [.ports[].port] | join(",")] | join(" ")' - <<<"$netpol_peers_only")" != "9000" ]]; then
  echo "allowExternal=false without ingressFrom must allow only rustfs pods (incl. helm test pod) in standalone mode" >&2
  exit 1
fi

if netpol_fail_open=$(render_distributed_network_policy \
  --set 'networkPolicy.ingressFrom[0].namespaceSelector.matchLabels.name=gateway' 2>&1); then
  echo "networkPolicy.ingressFrom with allowExternal=true must fail rendering" >&2
  exit 1
fi
if ! grep -q "networkPolicy.ingressFrom requires networkPolicy.allowExternal=false" <<<"$netpol_fail_open"; then
  echo "networkPolicy.ingressFrom with allowExternal=true must explain the failure, got '$netpol_fail_open'" >&2
  exit 1
fi

netpol_dns=$(render_distributed_network_policy \
  --set networkPolicy.allowExternalEgress=false \
  --set 'networkPolicy.dnsPorts={53}' \
  --set 'networkPolicy.dnsTo[0].namespaceSelector.matchLabels.kubernetes\.io/metadata\.name=kube-system')
netpol_dns_rule=$(yq eval '.spec.egress[0] | ([.ports[] | .protocol + "/" + (.port | tostring)] | join(",")) + ":" + .to[0].namespaceSelector.matchLabels["kubernetes.io/metadata.name"]' - <<<"$netpol_dns")
if [[ "$netpol_dns_rule" != "UDP/53,TCP/53:kube-system" ]]; then
  echo "networkPolicy.dnsPorts and dnsTo must shape the DNS egress rule, got '$netpol_dns_rule'" >&2
  exit 1
fi

netpol_no_dns=$(render_distributed_network_policy \
  --set networkPolicy.allowExternalEgress=false \
  --set 'networkPolicy.dnsPorts=null')
if [[ "$(yq eval '[.spec.egress[] | select((.ports // []) | length == 0)] | length' - <<<"$netpol_no_dns")" != "0" || "$(yq eval '[.spec.egress[].ports[].port] | join(",")' - <<<"$netpol_no_dns")" != "9000" ]]; then
  echo "Empty networkPolicy.dnsPorts must not render an allow-all egress rule" >&2
  exit 1
fi

netpol_labels=$(render_distributed_network_policy --set 'commonLabels.app\.kubernetes\.io/managed-by=argocd')
if [[ "$(grep -c 'app.kubernetes.io/managed-by:' <<<"$netpol_labels")" != "1" || "$(yq eval '.metadata.labels["app.kubernetes.io/managed-by"]' - <<<"$netpol_labels")" != "argocd" ]]; then
  echo "commonLabels must override the chart labels on the NetworkPolicy without duplicate keys" >&2
  exit 1
fi

render_network_policy_notes() {
  helm install rustfs "$CHART_DIR" --dry-run=client \
    --namespace rustfs \
    --set secret.rustfs.access_key=test-access-key \
    --set secret.rustfs.secret_key=test-secret-key \
    --set networkPolicy.enabled=true \
    --set networkPolicy.allowExternalEgress=false \
    --set config.rustfs.kms.enabled=true \
    "$@" | sed -n '/^NOTES:/,$p'
}
if ! grep -q "cannot reach the configured KMS or OTLP endpoint" <<<"$(render_network_policy_notes)"; then
  echo "NOTES must warn when KMS is enabled and egress is restricted without extraEgress" >&2
  exit 1
fi
if grep -q "cannot reach the configured KMS or OTLP endpoint" <<<"$(render_network_policy_notes --set 'networkPolicy.extraEgress[0].ports[0].port=8200')"; then
  echo "NOTES must not warn when extraEgress is set" >&2
  exit 1
fi
